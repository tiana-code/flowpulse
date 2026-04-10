package com.flowpulse.streaming.dto

data class LatestTelemetryValueDtoResponse(
    val tagCode: String,
    val value: Double,
    val timestamp: String
)

data class TagAggregationDto(
    val min: Double,
    val max: Double,
    val avg: Double,
    val count: Int
)

data class AggregatedMetricsDtoResponse(
    val aggregatedByTag: Map<String, TagAggregationDto>,
    val byVessel: Map<String, Map<String, Double>>,
    val vesselCount: Int,
    val timestamp: Long
)

enum class SseStatus { OK, ERROR }

data class SsePayload<T>(
    val status: SseStatus,
    val data: T?,
    val error: String? = null
)
