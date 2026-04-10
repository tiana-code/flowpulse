package com.flowpulse.controller

import com.flowpulse.streaming.TelemetryPollingSseService
import com.flowpulse.streaming.dto.AggregatedMetricsDtoResponse
import com.flowpulse.streaming.dto.LatestTelemetryValueDtoResponse
import com.flowpulse.streaming.dto.SsePayload
import jakarta.validation.constraints.NotBlank
import kotlinx.coroutines.flow.Flow
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean
import org.springframework.http.MediaType
import org.springframework.http.codec.ServerSentEvent
import org.springframework.validation.annotation.Validated
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/api/v1/telemetry")
@Validated
@ConditionalOnBean(TelemetryPollingSseService::class)
class TelemetryStreamController(
    private val pollingSseService: TelemetryPollingSseService
) {

    @GetMapping("/stream", produces = [MediaType.TEXT_EVENT_STREAM_VALUE])
    fun streamTelemetry(
        @NotBlank(message = "Vessel ID is required")
        @RequestParam vesselId: String,
        @RequestParam tagCodes: String,
        @RequestParam(defaultValue = "5") intervalSeconds: Int
    ): Flow<ServerSentEvent<SsePayload<List<LatestTelemetryValueDtoResponse>>>> =
        pollingSseService.pollLatestValuesAsSse(vesselId, tagCodes, intervalSeconds)

    @GetMapping("/stream/aggregated", produces = [MediaType.TEXT_EVENT_STREAM_VALUE])
    fun streamAggregatedMetrics(
        @RequestParam(required = false) vesselIds: String?,
        @RequestParam tagCodes: String,
        @RequestParam(defaultValue = "30") intervalSeconds: Int
    ): Flow<ServerSentEvent<SsePayload<AggregatedMetricsDtoResponse>>> =
        pollingSseService.pollAggregatedMetricsAsSse(vesselIds, tagCodes, intervalSeconds)
}