package com.flowpulse.consumer

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import com.flowpulse.events.FleetIntelAnomalyEvent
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
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

class NatsEventConsumerTest {

    private val natsConnection = mockk<Connection>(relaxed = true)
    private val objectMapper = ObjectMapper().registerKotlinModule().apply {
        findAndRegisterModules()
    }
    private val inboxHandler = mockk<InboxEventHandler>(relaxed = true)
    private val natsDispatcher = mockk<Dispatcher>(relaxed = true)
    private val messageHandlerSlot = slot<MessageHandler>()

    private lateinit var consumer: NatsEventConsumer

    @BeforeEach
    fun setUp() {
        every { natsConnection.createDispatcher(capture(messageHandlerSlot)) } returns natsDispatcher

        coEvery { inboxHandler.handleAnomaly(any()) } returns HandleResult.Processed
        coEvery { inboxHandler.handleInsight(any()) } returns HandleResult.Processed
        coEvery { inboxHandler.handleRecommendation(any()) } returns HandleResult.Processed
        coEvery { inboxHandler.handleAlert(any()) } returns HandleResult.Processed

        consumer = NatsEventConsumer(
            natsConnection = natsConnection,
            objectMapper = objectMapper,
            inboxHandler = inboxHandler,
            fleetIntelAnomalySubject = "custom.anomaly",
            fleetIntelInsightSubject = "custom.insight",
            decisionRecommendationSubject = "custom.decision",
            alertTriggeredSubject = "custom.alert"
        )
    }

    @Test
    fun `subscribe creates dispatcher and subscribes to all configured subjects`() {
        consumer.subscribe()

        io.mockk.verify {
            natsDispatcher.subscribe("custom.anomaly")
            natsDispatcher.subscribe("custom.insight")
            natsDispatcher.subscribe("custom.decision")
            natsDispatcher.subscribe("custom.alert")
        }
    }

    @Test
    fun `routes anomaly message to correct handler using exact match`() = runTest {
        val anomalyEvent = FleetIntelAnomalyEvent(
            eventId = UUID.randomUUID(),
            vesselId = "vessel-001",
            vesselName = "Test Vessel",
            anomalyType = "SPEED",
            title = "Speed anomaly",
            description = "Unexpected speed change",
            rootCause = null,
            detailedAnalysis = null,
            severity = "HIGH",
            confidenceLevel = 0.9,
            detectedAt = Instant.now(),
            estimatedCost = BigDecimal.ZERO,
            potentialSavings = null,
            currency = "USD",
            recommendedAction = "Investigate",
            actionInstructions = null,
            alternativeActions = null,
            tags = listOf("speed")
        )
        val payload = objectMapper.writeValueAsBytes(anomalyEvent)

        val incomingMessage = mockk<Message>(relaxed = true)
        every { incomingMessage.data } returns payload
        every { incomingMessage.subject } returns "custom.anomaly"

        consumer.subscribe()
        messageHandlerSlot.captured.onMessage(incomingMessage)

        coVerify(timeout = 1000) { inboxHandler.handleAnomaly(any()) }
    }

    @Test
    fun `unsubscribe closes dispatcher and drains scope`() {
        consumer.subscribe()
        consumer.unsubscribe()

        io.mockk.verify { natsConnection.closeDispatcher(natsDispatcher) }
    }
}
