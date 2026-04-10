package com.flowpulse.consumer

import com.fasterxml.jackson.databind.ObjectMapper
import com.flowpulse.events.TelemetryEvent
import io.github.oshai.kotlinlogging.KotlinLogging
import io.nats.client.Connection
import io.nats.client.Dispatcher
import io.nats.client.JetStream
import io.nats.client.JetStreamSubscription
import io.nats.client.PullSubscribeOptions
import io.nats.client.api.ConsumerConfiguration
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
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit

private val logger = KotlinLogging.logger {}

private const val MAX_CONCURRENT_HANDLERS = 64
private const val FETCH_BATCH_SIZE = 100
private const val FETCH_TIMEOUT_MS = 500L
private const val POLL_INTERVAL_MS = 100L
private const val SHUTDOWN_TIMEOUT_SECONDS = 5L

@Component
@ConditionalOnProperty(name = ["nats.enabled"], havingValue = "true", matchIfMissing = true)
@ConditionalOnBean(TelemetryEventHandler::class)
class NatsTelemetryConsumer(
    private val natsConnection: Connection,
    private val objectMapper: ObjectMapper,
    private val telemetryEventHandler: TelemetryEventHandler,
    private val jetStream: JetStream? = null,
    @Value("\${nats.subjects.telemetry-aggregate:flowpulse.telemetry.aggregate.arrived}")
    private val telemetrySubject: String,
    @Value("\${nats.subjects.telemetry-partitioned:flowpulse.*.telemetry.>}")
    private val partitionedSubject: String,
    @Value("\${nats.jetstream.enabled:true}")
    private val jetStreamEnabled: Boolean,
    @Value("\${nats.jetstream.stream-name:FLOWPULSE_TELEMETRY}")
    private val streamName: String,
    @Value("\${nats.jetstream.consumer-name:flowpulse-telemetry-consumer}")
    private val consumerName: String,
    @Value("\${nats.jetstream.ack-wait-seconds:30}")
    private val ackWaitSeconds: Long,
    @Value("\${nats.jetstream.max-deliver:5}")
    private val maxDeliver: Long,
    @Value("\${nats.jetstream.max-ack-pending:1000}")
    private val maxAckPending: Long
) {

    private var natsDispatcher: Dispatcher? = null
    private var jetStreamSubscription: JetStreamSubscription? = null
    private var pollingExecutor: ScheduledExecutorService? = null
    private val processingScope = CoroutineScope(Dispatchers.Default + SupervisorJob())
    private val concurrencyLimit = Semaphore(MAX_CONCURRENT_HANDLERS)

    @PostConstruct
    fun subscribe() {
        if (jetStreamEnabled && jetStream != null) {
            subscribeJetStream()
        } else {
            subscribeCoreNats()
        }
    }

    private fun subscribeJetStream() {
        logger.info { "Subscribing to JetStream stream '$streamName' with durable consumer '$consumerName'" }

        try {
            val consumerConfig = ConsumerConfiguration.builder()
                .durable(consumerName)
                .ackWait(Duration.ofSeconds(ackWaitSeconds))
                .maxDeliver(maxDeliver)
                .maxAckPending(maxAckPending)
                .build()

            val pullOptions = PullSubscribeOptions.builder()
                .stream(streamName)
                .configuration(consumerConfig)
                .build()

            jetStreamSubscription = jetStream!!.subscribe(telemetrySubject, pullOptions)

            pollingExecutor = Executors.newSingleThreadScheduledExecutor { runnable ->
                Thread.ofVirtual().name("jetstream-telemetry-poller").unstarted(runnable)
            }

            pollingExecutor!!.scheduleWithFixedDelay(
                { pollAndProcessMessages() },
                0, POLL_INTERVAL_MS, TimeUnit.MILLISECONDS
            )

            logger.info { "JetStream subscription active (ackWait=${ackWaitSeconds}s, maxDeliver=$maxDeliver, maxAckPending=$maxAckPending)" }
        } catch (subscriptionException: Exception) {
            logger.warn(subscriptionException) {
                "JetStream subscription failed, falling back to core NATS"
            }
            subscribeCoreNats()
        }
    }

    private fun pollAndProcessMessages() {
        try {
            val fetchedMessages = jetStreamSubscription
                ?.fetch(FETCH_BATCH_SIZE, Duration.ofMillis(FETCH_TIMEOUT_MS))
                ?: return

            for (message in fetchedMessages) {
                try {
                    val telemetryEvent = objectMapper.readValue(message.data, TelemetryEvent::class.java)

                    processingScope.launch {
                        concurrencyLimit.acquire()
                        try {
                            when (val result = telemetryEventHandler.handle(telemetryEvent)) {
                                is HandleResult.Processed, is HandleResult.Duplicate -> message.ack()
                                is HandleResult.RetryLater -> {
                                    logger.warn { "Handler requested retry: ${result.reason}" }
                                    message.nak()
                                }

                                is HandleResult.Rejected -> {
                                    logger.warn { "Handler rejected message: ${result.reason}" }
                                    message.term()
                                }
                            }
                        } catch (handlerException: Exception) {
                            logger.error(handlerException) { "Error handling telemetry event, will be redelivered" }
                            message.nak()
                        } finally {
                            concurrencyLimit.release()
                        }
                    }
                } catch (deserializationException: Exception) {
                    logger.error(deserializationException) {
                        "Poison message on subject=${message.subject} (${message.data.size} bytes), terminating"
                    }
                    message.term()
                }
            }
        } catch (fetchException: Exception) {
            logger.warn(fetchException) { "Error fetching JetStream messages" }
        }
    }

    private fun subscribeCoreNats() {
        logger.info { "Subscribing to core NATS: flat=$telemetrySubject, partitioned=$partitionedSubject" }

        natsDispatcher = natsConnection.createDispatcher { incomingMessage ->
            try {
                val telemetryEvent = objectMapper.readValue(incomingMessage.data, TelemetryEvent::class.java)
                processingScope.launch {
                    try {
                        telemetryEventHandler.handle(telemetryEvent)
                    } catch (handlerException: Exception) {
                        logger.error(handlerException) { "Error handling telemetry event" }
                    }
                }
            } catch (deserializationException: Exception) {
                logger.error(deserializationException) { "Error processing telemetry message from subject: ${incomingMessage.subject}" }
            }
        }

        natsDispatcher?.subscribe(telemetrySubject)
        natsDispatcher?.subscribe(partitionedSubject)

        logger.info { "Subscribed to telemetry events (core NATS)" }
    }

    @PreDestroy
    fun unsubscribe() {
        pollingExecutor?.let {
            logger.info { "Shutting down JetStream consumer" }
            it.shutdown()
            it.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        }
        jetStreamSubscription?.unsubscribe()
        natsDispatcher?.let {
            logger.info { "Unsubscribing from NATS" }
            natsConnection.closeDispatcher(it)
        }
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
    }
}
