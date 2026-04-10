package com.flowpulse.consumer

import com.fasterxml.jackson.databind.ObjectMapper
import com.flowpulse.events.AlertTriggeredEvent
import com.flowpulse.events.DecisionRecommendationEvent
import com.flowpulse.events.FleetIntelAnomalyEvent
import com.flowpulse.events.FleetIntelInsightEvent
import io.github.oshai.kotlinlogging.KotlinLogging
import io.nats.client.Connection
import io.nats.client.Dispatcher
import io.nats.client.Message
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeout
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component

private val logger = KotlinLogging.logger {}

private const val MAX_CONCURRENT_HANDLERS = 64
private const val SHUTDOWN_TIMEOUT_SECONDS = 5L

@Component
@ConditionalOnProperty(name = ["nats.enabled"], havingValue = "true", matchIfMissing = true)
@ConditionalOnBean(InboxEventHandler::class)
class NatsEventConsumer(
    private val natsConnection: Connection,
    private val objectMapper: ObjectMapper,
    private val inboxHandler: InboxEventHandler,
    @Value("\${nats.subjects.fleet-intel-anomaly:flowpulse.fleetintel.anomaly}")
    private val fleetIntelAnomalySubject: String,
    @Value("\${nats.subjects.fleet-intel-insight:flowpulse.fleetintel.insight}")
    private val fleetIntelInsightSubject: String,
    @Value("\${nats.subjects.decision-recommendation:flowpulse.decision.recommendation}")
    private val decisionRecommendationSubject: String,
    @Value("\${nats.subjects.alert-triggered:flowpulse.alert.triggered}")
    private val alertTriggeredSubject: String
) {

    private var natsDispatcher: Dispatcher? = null
    private val processingScope = CoroutineScope(Dispatchers.Default + SupervisorJob())
    private val concurrencyLimit = Semaphore(MAX_CONCURRENT_HANDLERS)
    private lateinit var subjectHandlers: Map<String, suspend (ByteArray) -> HandleResult>

    @PostConstruct
    fun subscribe() {
        subjectHandlers = mapOf(
            fleetIntelAnomalySubject to { payload ->
                val event = objectMapper.readValue(payload, FleetIntelAnomalyEvent::class.java)
                inboxHandler.handleAnomaly(event)
            },
            fleetIntelInsightSubject to { payload ->
                val event = objectMapper.readValue(payload, FleetIntelInsightEvent::class.java)
                inboxHandler.handleInsight(event)
            },
            decisionRecommendationSubject to { payload ->
                val event = objectMapper.readValue(payload, DecisionRecommendationEvent::class.java)
                inboxHandler.handleRecommendation(event)
            },
            alertTriggeredSubject to { payload ->
                val event = objectMapper.readValue(payload, AlertTriggeredEvent::class.java)
                inboxHandler.handleAlert(event)
            }
        )

        natsDispatcher = natsConnection.createDispatcher { incomingMessage ->
            try {
                handleMessage(incomingMessage)
            } catch (processingException: Exception) {
                logger.error(processingException) {
                    "Error processing message from ${incomingMessage.subject}"
                }
            }
        }

        subjectHandlers.keys.forEach { subject ->
            natsDispatcher?.subscribe(subject)
        }

        logger.info { "Subscribed to NATS subjects: ${subjectHandlers.keys}" }
    }

    @PreDestroy
    fun unsubscribe() {
        natsDispatcher?.let { natsConnection.closeDispatcher(it) }
        runBlocking {
            try {
                withTimeout(SHUTDOWN_TIMEOUT_SECONDS * 1000) {
                    processingScope.coroutineContext[Job]?.children?.forEach { it.join() }
                }
            } catch (_: Exception) {
                logger.warn { "Timed out waiting for in-flight handlers to complete" }
            }
        }
        processingScope.cancel()
        logger.info { "Unsubscribed from NATS subjects" }
    }

    private fun handleMessage(incomingMessage: Message) {
        val handler = subjectHandlers[incomingMessage.subject]
        if (handler == null) {
            logger.warn { "No handler for subject: ${incomingMessage.subject}" }
            return
        }

        processingScope.launch {
            concurrencyLimit.acquire()
            try {
                val result = handler(incomingMessage.data)
                when (result) {
                    is HandleResult.Processed -> logger.debug { "Processed event from ${incomingMessage.subject}" }
                    is HandleResult.Duplicate -> logger.debug { "Duplicate event ignored from ${incomingMessage.subject}" }
                    is HandleResult.Rejected -> logger.warn { "Event rejected from ${incomingMessage.subject}: ${result.reason}" }
                    is HandleResult.RetryLater -> logger.warn { "Event retry requested from ${incomingMessage.subject}: ${result.reason}" }
                }
            } catch (handlerException: Exception) {
                logger.error(handlerException) { "Error handling event from ${incomingMessage.subject}" }
            } finally {
                concurrencyLimit.release()
            }
        }
    }
}
