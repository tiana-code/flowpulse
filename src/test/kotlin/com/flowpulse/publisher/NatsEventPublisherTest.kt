package com.flowpulse.publisher

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.flowpulse.events.VesselEventDetected
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.nats.client.Connection
import io.nats.client.JetStream
import io.nats.client.impl.NatsMessage
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class NatsEventPublisherTest {

    private val natsConnection = mockk<Connection>()
    private val objectMapper = ObjectMapper().registerKotlinModule().apply {
        findAndRegisterModules()
    }

    private lateinit var publisher: NatsEventPublisher

    @BeforeEach
    fun setUp() {
        publisher = NatsEventPublisher(
            natsConnection = natsConnection,
            objectMapper = objectMapper,
            aggregateArrivedSubject = "flowpulse.telemetry.aggregate.arrived",
            vesselEventDetectedSubject = "flowpulse.events.vessel.detected",
            backfillReceivedSubject = "flowpulse.telemetry.backfill.received",
            modeTransitionSubject = "flowpulse.vessel.mode.transition"
        )
    }

    @Test
    fun `publishAggregateArrived returns BestEffort results via core NATS`() {
        val capturedSubjects = mutableListOf<String>()
        every { natsConnection.publish(capture(capturedSubjects), any<ByteArray>()) } returns Unit

        val results = publisher.publishAggregateArrived(
            vesselId = "vessel-001",
            batchId = UUID.randomUUID(),
            tagCodes = listOf("SPEED", "FUEL"),
            orgId = "org-alpha",
            dataSource = "EMULATED"
        )

        assertEquals(3, results.size)
        assertTrue(results.all { it is PublishResult.BestEffort })
        assertTrue(capturedSubjects.any { it.startsWith("flowpulse.org-alpha.telemetry.vessel-001") })
        assertTrue(capturedSubjects.any { it.contains("emulated") })
        assertTrue(capturedSubjects.contains("flowpulse.telemetry.aggregate.arrived"))
    }

    @Test
    fun `publishAggregateArrived returns Persisted then BestEffort on JetStream failure`() {
        val jetStream = mockk<JetStream>()
        val publisherWithJetStream = NatsEventPublisher(
            natsConnection = natsConnection,
            objectMapper = objectMapper,
            jetStream = jetStream,
            aggregateArrivedSubject = "flowpulse.telemetry.aggregate.arrived",
            vesselEventDetectedSubject = "flowpulse.events.vessel.detected",
            backfillReceivedSubject = "flowpulse.telemetry.backfill.received",
            modeTransitionSubject = "flowpulse.vessel.mode.transition"
        )

        every { jetStream.publish(any<NatsMessage>()) } throws RuntimeException("JetStream unavailable")
        every { natsConnection.publish(any<String>(), any<ByteArray>()) } returns Unit

        val results = publisherWithJetStream.publishAggregateArrived(
            vesselId = "vessel-002",
            batchId = UUID.randomUUID(),
            tagCodes = listOf("RPM")
        )

        assertTrue(results.all { it is PublishResult.BestEffort })
        verify(atLeast = 1) { natsConnection.publish(any<String>(), any<ByteArray>()) }
    }

    @Test
    fun `publishVesselEvent dispatches to correct subject via core NATS`() = runTest {
        every { natsConnection.publish(any<String>(), any<ByteArray>()) } returns Unit

        val event = VesselEventDetected(
            vesselId = "vessel-003",
            eventType = "SPEED_ANOMALY",
            fieldName = "speedKnots",
            oldValue = "12.0",
            newValue = "24.5",
            detectedAt = Instant.now()
        )

        val results = publisher.publishVesselEvent(event)

        assertEquals(1, results.size)
        assertTrue(results.first() is PublishResult.BestEffort)
        verify(exactly = 1) {
            natsConnection.publish("flowpulse.events.vessel.detected", any<ByteArray>())
        }
    }

    @Test
    fun `publishAggregateArrived without dataSource publishes only two subjects`() {
        val capturedSubjects = mutableListOf<String>()
        every { natsConnection.publish(capture(capturedSubjects), any<ByteArray>()) } returns Unit

        val results = publisher.publishAggregateArrived(
            vesselId = "vessel-004",
            batchId = UUID.randomUUID(),
            tagCodes = listOf("HEADING"),
            dataSource = null
        )

        assertEquals(2, results.size)
        assertTrue(capturedSubjects.none { it.contains("null") })
    }
}
