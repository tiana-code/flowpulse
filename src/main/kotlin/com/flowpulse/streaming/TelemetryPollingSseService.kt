package com.flowpulse.streaming

import com.flowpulse.streaming.dto.AggregatedMetricsDtoResponse
import com.flowpulse.streaming.dto.LatestTelemetryValueDtoResponse
import com.flowpulse.streaming.dto.SsePayload
import com.flowpulse.streaming.dto.SseStatus
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.isActive
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.http.codec.ServerSentEvent
import org.springframework.stereotype.Service

private val logger = KotlinLogging.logger {}

@Service
@ConditionalOnBean(TelemetryQueryService::class)
class TelemetryPollingSseService(
    private val telemetryQueryService: TelemetryQueryService
) {

    fun pollLatestValuesAsSse(
        vesselId: String,
        rawTagCodes: String,
        intervalSeconds: Int
    ): Flow<ServerSentEvent<SsePayload<List<LatestTelemetryValueDtoResponse>>>> {
        val pollingIntervalMs = validateInterval(intervalSeconds, min = 1, max = 60)
        val tagCodes = parseAndValidateCommaSeparated(rawTagCodes, "tagCodes")

        logger.info {
            "Starting telemetry polling for vessel=$vesselId, tags=$tagCodes, " +
                    "interval=${pollingIntervalMs / 1000}s"
        }

        return ssePollingFlow(pollingIntervalMs, "telemetry") {
            telemetryQueryService.getLatestValues(vesselId, tagCodes)
        }
    }

    fun pollAggregatedMetricsAsSse(
        rawVesselIds: String?,
        rawTagCodes: String,
        intervalSeconds: Int
    ): Flow<ServerSentEvent<SsePayload<AggregatedMetricsDtoResponse>>> {
        val pollingIntervalMs = validateInterval(intervalSeconds, min = 5, max = 300)
        val tagCodes = parseAndValidateCommaSeparated(rawTagCodes, "tagCodes")
        val vesselIds = rawVesselIds?.let {
            parseAndValidateCommaSeparated(it, "vesselIds")
        }

        logger.info {
            "Starting aggregated metrics polling, vessels=${vesselIds ?: "all"}, " +
                    "tags=$tagCodes, interval=${pollingIntervalMs / 1000}s"
        }

        return ssePollingFlow(pollingIntervalMs, "aggregated-metrics") {
            telemetryQueryService.getAggregatedMetrics(vesselIds, tagCodes)
        }
    }

    private fun parseAndValidateCommaSeparated(input: String, paramName: String): List<String> {
        val parsed = input.split(",").map { it.trim() }.filter { it.isNotBlank() }
        require(parsed.isNotEmpty()) { "$paramName must contain at least one non-empty value" }
        return parsed
    }

    private fun validateInterval(intervalSeconds: Int, min: Int, max: Int): Long {
        require(intervalSeconds in min..max) {
            "intervalSeconds must be between $min and $max, got $intervalSeconds"
        }
        return intervalSeconds.toLong() * 1000
    }

    private fun <T> ssePollingFlow(
        pollingIntervalMs: Long,
        eventName: String,
        fetch: suspend () -> T
    ): Flow<ServerSentEvent<SsePayload<T>>> = flow {
        var sequenceId = 0L
        var previousData: T? = null
        while (currentCoroutineContext().isActive) {
            val sseEvent = try {
                val fetchedData = fetch()
                if (fetchedData == previousData && sequenceId > 0) {
                    ServerSentEvent.builder<SsePayload<T>>()
                        .id(sequenceId.toString())
                        .event("heartbeat")
                        .build()
                } else {
                    previousData = fetchedData
                    ServerSentEvent.builder<SsePayload<T>>()
                        .id(sequenceId.toString())
                        .event(eventName)
                        .data(SsePayload(status = SseStatus.OK, data = fetchedData))
                        .build()
                }
            } catch (fetchException: Exception) {
                logger.warn { "Error polling ($eventName): ${fetchException.message}" }
                previousData = null
                ServerSentEvent.builder<SsePayload<T>>()
                    .id(sequenceId.toString())
                    .event("error")
                    .data(SsePayload(status = SseStatus.ERROR, data = null, error = fetchException.message))
                    .build()
            }
            emit(sseEvent)
            sequenceId++
            delay(pollingIntervalMs)
        }
    }
}
