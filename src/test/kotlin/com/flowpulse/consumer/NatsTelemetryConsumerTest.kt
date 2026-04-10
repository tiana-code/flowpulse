package com.flowpulse.consumer

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.flowpulse.events.DataSource
import com.flowpulse.events.TelemetryEvent
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.nats.client.Connection
import io.nats.client.Dispatcher
import io.nats.client.Message
import io.nats.client.MessageHandler
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.time.Instant

class NatsTelemetryConsumerTest {

    private val natsConnection = mockk<Connection>(relaxed = true)
    private val objectMapper = ObjectMapper().registerKotlinModule().apply {
        findAndRegisterModules()
    }
    private val telemetryHandler = mockk<TelemetryEventHandler>(relaxed = true)
    private val natsDispatcher = mockk<Dispatcher>(relaxed = true)
    private val messageHandlerSlot = slot<MessageHandler>()

    private lateinit var consumer: NatsTelemetryConsumer

    @BeforeEach
    fun setUp() {
        every { natsConnection.createDispatcher(capture(messageHandlerSlot)) } returns natsDispatcher

        coEvery { telemetryHandler.handle(any()) } returns HandleResult.Processed

        consumer = NatsTelemetryConsumer(
            natsConnection = natsConnection,
            objectMapper = objectMapper,
            telemetryEventHandler = telemetryHandler,
            telemetrySubject = "flowpulse.telemetry.aggregate.arrived",
            partitionedSubject = "flowpulse.*.telemetry.>",
            jetStreamEnabled = false,
            streamName = "FLOWPULSE_TELEMETRY",
            consumerName = "flowpulse-telemetry-consumer",
            ackWaitSeconds = 30,
            maxDeliver = 5,
            maxAckPending = 1000
        )
    }

    @Test
    fun `subscribe creates dispatcher and subscribes to both subjects`() {
        consumer.subscribe()

        io.mockk.verify {
            natsConnection.createDispatcher(any<MessageHandler>())
            natsDispatcher.subscribe("flowpulse.telemetry.aggregate.arrived")
            natsDispatcher.subscribe("flowpulse.*.telemetry.>")
        }
    }

    @Test
    fun `unsubscribe closes dispatcher`() {
        consumer.subscribe()
        consumer.unsubscribe()

        io.mockk.verify {
            natsConnection.closeDispatcher(natsDispatcher)
        }
    }

    @Test
    fun `TelemetryEvent serialization round-trip`() {
        val originalEvent = TelemetryEvent(
            vesselId = "vessel-001",
            tagCode = "SPEED_THROUGH_WATER",
            value = 14.5,
            timestamp = Instant.parse("2026-01-01T12:00:00Z"),
            quality = "GOOD",
            dataSource = DataSource.EMULATED
        )

        val serializedPayload = objectMapper.writeValueAsBytes(originalEvent)
        val deserializedEvent = objectMapper.readValue(serializedPayload, TelemetryEvent::class.java)

        assertEquals("vessel-001", deserializedEvent.vesselId)
        assertEquals("SPEED_THROUGH_WATER", deserializedEvent.tagCode)
        assertEquals(14.5, deserializedEvent.value)
        assertEquals(DataSource.EMULATED, deserializedEvent.dataSource)
    }

    @Test
    fun `dispatches deserialized TelemetryEvent to handler`() = runTest {
        val telemetryEvent = TelemetryEvent(
            vesselId = "vessel-001",
            tagCode = "SPEED_THROUGH_WATER",
            value = 14.5,
            timestamp = Instant.parse("2026-01-01T12:00:00Z"),
            quality = "GOOD",
            dataSource = DataSource.EMULATED
        )
        val serializedPayload = objectMapper.writeValueAsBytes(telemetryEvent)

        val incomingMessage = mockk<Message>(relaxed = true)
        every { incomingMessage.data } returns serializedPayload
        every { incomingMessage.subject } returns "flowpulse.telemetry.aggregate.arrived"

        consumer.subscribe()
        messageHandlerSlot.captured.onMessage(incomingMessage)

        coVerify(timeout = 1000) { telemetryHandler.handle(telemetryEvent) }
    }
}
