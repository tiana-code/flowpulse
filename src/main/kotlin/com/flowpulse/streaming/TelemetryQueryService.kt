package com.flowpulse.streaming

import com.flowpulse.streaming.dto.AggregatedMetricsDtoResponse
import com.flowpulse.streaming.dto.LatestTelemetryValueDtoResponse

interface TelemetryQueryService {
    suspend fun getLatestValues(vesselId: String, tagCodes: List<String>): List<LatestTelemetryValueDtoResponse>
    suspend fun getAggregatedMetrics(vesselIds: List<String>?, tagCodes: List<String>): AggregatedMetricsDtoResponse
}
