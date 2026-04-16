package com.flowpulse.publisher

import com.fasterxml.jackson.databind.ObjectMapper
import com.flowpulse.events.AggregateArrivedEvent
import com.flowpulse.events.BackfillReceivedEvent
import com.flowpulse.events.DataSource
import com.flowpulse.events.ModeTransitionEvent
import com.flowpulse.events.VesselEventDetected
import io.github.oshai.kotlinlogging.KotlinLogging
import io.nats.client.Connection
import io.nats.client.JetStream
import io.nats.client.impl.Headers
import io.nats.client.impl.NatsMessage
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import java.time.Instant
import java.util.UUID

private val logger = KotlinLogging.logger {}

@Component
@ConditionalOnProperty(name = ["nats.enabled"], havingValue = "true", matchIfMissing = true)
class NatsEventPublisher(
    private val natsConnection: Connection,
    private val objectMapper: ObjectMapper,
    private val jetStream: JetStream? = null,
    @Value("\${nats.subjects.aggregate-arrived:flowpulse.telemetry.aggregate.arrived}")
    private val aggregateArrivedSubject: String,
    @Value("\${nats.subjects.vessel-event-detected:flowpulse.events.vessel.detected}")
    private val vesselEventDetectedSubject: String,
    @Value("\${nats.subjects.backfill-received:flowpulse.telemetry.backfill.received}")
    private val backfillReceivedSubject: String,
    @Value("\${nats.subjects.mode-transition:flowpulse.vessel.mode.transition}")
    private val modeTransitionSubject: String
) {

    fun publishAggregateArrived(
        vesselId: String,
        batchId: UUID,
        tagCodes: List<String>,
        orgId: String = "default",
        userId: String? = null,
        dataSource: String? = null
    ): List<PublishResult> {
        val eventId = UUID.randomUUID()
        val event = AggregateArrivedEvent(
            eventId = eventId,
            vesselId = vesselId,
            batchId = batchId,
            tagCodes = tagCodes,
            timestamp = Instant.now(),
            orgId = orgId,
            userId = userId,
            dataSource = dataSource?.let { runCatching { DataSource.valueOf(it.uppercase()) }.getOrNull() }
        )
        val payload = objectMapper.writeValueAsBytes(event)

        val targetSubjects = buildList {
            add("flowpulse.$orgId.telemetry.$vesselId.aggregate")
            dataSource?.let { add("flowpulse.telemetry.${it.lowercase()}.$vesselId") }
            add(aggregateArrivedSubject)
        }

        return publishToSubjects(targetSubjects, payload, eventId, "aggregate-arrived vessel=$vesselId batch=$batchId")
    }

    suspend fun publishAggregateArrivedAsync(
        vesselId: String,
        batchId: UUID,
        tagCodes: List<String>,
        orgId: String = "default",
        userId: String? = null,
        dataSource: String? = null
    ): List<PublishResult> = withContext(Dispatchers.IO) {
        publishAggregateArrived(vesselId, batchId, tagCodes, orgId, userId, dataSource)
    }

    suspend fun publishVesselEvent(event: VesselEventDetected): List<PublishResult> =
        withContext(Dispatchers.IO) {
            val payload = objectMapper.writeValueAsBytes(event)
            publishToSubjects(
                listOf(vesselEventDetectedSubject),
                payload,
                event.eventId,
                "vessel-event type=${event.eventType} vessel=${event.vesselId}"
            )
        }

    suspend fun publishBackfillReceived(
        vesselId: String,
        oldestTimestamp: Instant,
        newestTimestamp: Instant,
        pointCount: Int,
        dataSource: DataSource
    ): List<PublishResult> {
        val event = BackfillReceivedEvent(
            vesselId = vesselId,
            oldestTimestamp = oldestTimestamp,
            newestTimestamp = newestTimestamp,
            pointCount = pointCount,
            dataSource = dataSource
        )
        return withContext(Dispatchers.IO) {
            val payload = objectMapper.writeValueAsBytes(event)
            publishToSubjects(
                listOf(backfillReceivedSubject),
                payload,
                event.eventId,
                "backfill-received vessel=$vesselId points=$pointCount oldest=$oldestTimestamp"
            )
        }
    }

    suspend fun publishModeTransition(
        vesselId: String,
        previousMode: String?,
        newMode: String,
        transitionTime: Instant,
        speedKnots: Double? = null,
        latitude: Double? = null,
        longitude: Double? = null,
        userId: String? = null,
        dataSource: DataSource? = null
    ): List<PublishResult> {
        val event = ModeTransitionEvent(
            vesselId = vesselId,
            previousMode = previousMode,
            newMode = newMode,
            transitionTime = transitionTime,
            speedKnots = speedKnots,
            latitude = latitude,
            longitude = longitude,
            userId = userId,
            dataSource = dataSource
        )
        return withContext(Dispatchers.IO) {
            val payload = objectMapper.writeValueAsBytes(event)
            publishToSubjects(
                listOf("$modeTransitionSubject.$vesselId", modeTransitionSubject),
                payload,
                event.eventId,
                "mode-transition vessel=$vesselId $previousMode -> $newMode"
            )
        }
    }

    private fun publishToSubjects(
        targetSubjects: List<String>,
        payload: ByteArray,
        eventId: UUID,
        description: String
    ): List<PublishResult> {
        val headers = Headers().add("Nats-Msg-Id", eventId.toString())

        return targetSubjects.map { subject ->
            try {
                val jsResult = jetStream?.publish(
                    NatsMessage.builder()
                        .subject(subject)
                        .data(payload)
                        .headers(headers)
                        .build()
                )
                if (jsResult != null) {
                    logger.debug { "Published $description to $subject (seq=${jsResult.seqno})" }
                    PublishResult.Persisted(subject, jsResult.seqno)
                } else {
                    publishCoreNats(subject, payload, description)
                }
            } catch (publishException: Exception) {
                logger.warn(publishException) { "JetStream publish failed for $description, falling back to core NATS" }
                try {
                    publishCoreNats(subject, payload, description)
                } catch (coreNatsException: Exception) {
                    logger.error(coreNatsException) { "Core NATS publish also failed for $description to $subject" }
                    PublishResult.Failed(subject, coreNatsException.message ?: "Unknown error")
                }
            }
        }
    }

    private fun publishCoreNats(subject: String, payload: ByteArray, description: String): PublishResult {
        natsConnection.publish(subject, payload)
        logger.debug { "Published $description to $subject via core NATS" }
        return PublishResult.BestEffort(subject)
    }
}
