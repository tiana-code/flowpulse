package com.flowpulse.events

import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

enum class EventSeverity { CRITICAL, HIGH, MEDIUM, LOW, INFO }

enum class DataSource { REAL, EMULATED, BACKFILL, HISTORICAL }

data class AggregateArrivedEvent(
    val eventId: UUID,
    val vesselId: String,
    val batchId: UUID,
    val tagCodes: List<String>,
    val timestamp: Instant,
    val orgId: String = "default",
    val userId: String? = null,
    val dataSource: DataSource? = null
)

data class VesselEventDetected(
    val eventId: UUID = UUID.randomUUID(),
    val vesselId: String,
    val eventType: String,
    val fieldName: String?,
    val oldValue: String?,
    val newValue: String?,
    val severity: EventSeverity = EventSeverity.INFO,
    val detectedAt: Instant,
    val latitude: Double? = null,
    val longitude: Double? = null,
    val speedKnots: Double? = null,
    val userId: String? = null
)

data class BackfillReceivedEvent(
    val eventId: UUID = UUID.randomUUID(),
    val vesselId: String,
    val oldestTimestamp: Instant,
    val newestTimestamp: Instant,
    val pointCount: Int,
    val dataSource: DataSource,
    val detectedAt: Instant = Instant.now()
) {
    init {
        require(pointCount >= 0) { "pointCount must be non-negative" }
        require(!newestTimestamp.isBefore(oldestTimestamp)) {
            "newestTimestamp must be >= oldestTimestamp" }
    }
}

data class ModeTransitionEvent(
    val eventId: UUID = UUID.randomUUID(),
    val vesselId: String,
    val previousMode: String?,
    val newMode: String,
    val transitionTime: Instant,
    val speedKnots: Double? = null,
    val latitude: Double? = null,
    val longitude: Double? = null,
    val userId: String? = null,
    val dataSource: DataSource? = null,
    val detectedAt: Instant = Instant.now()
)

data class TelemetryEvent(
    val vesselId: String,
    val tagCode: String,
    val value: Double,
    val timestamp: Instant,
    val quality: String? = null,
    val userId: String? = null,
    val dataSource: DataSource = DataSource.REAL
)

data class FleetIntelAnomalyEvent(
    val eventId: UUID,
    val vesselId: String,
    val vesselName: String,
    val anomalyType: String,
    val title: String,
    val description: String,
    val rootCause: String?,
    val detailedAnalysis: String?,
    val severity: String,
    val confidenceLevel: Double?,
    val detectedAt: Instant,
    val estimatedCost: BigDecimal?,
    val potentialSavings: BigDecimal?,
    val currency: String?,
    val recommendedAction: String?,
    val actionInstructions: List<String>?,
    val alternativeActions: List<AlternativeAction>?,
    val tags: List<String>?
)

data class FleetIntelInsightEvent(
    val eventId: UUID,
    val vesselId: String,
    val vesselName: String,
    val insightType: String,
    val title: String,
    val description: String,
    val analysis: String?,
    val confidenceLevel: Double?,
    val generatedAt: Instant,
    val potentialSavings: BigDecimal?,
    val currency: String?,
    val recommendedAction: String?,
    val tags: List<String>?
)

data class DecisionRecommendationEvent(
    val eventId: UUID,
    val vesselId: String,
    val vesselName: String,
    val recommendationType: String,
    val title: String,
    val description: String,
    val rootCause: String?,
    val detailedAnalysis: String?,
    val priority: String,
    val confidenceLevel: Double?,
    val generatedAt: Instant,
    val deadline: Instant?,
    val estimatedCost: BigDecimal?,
    val potentialSavings: BigDecimal?,
    val riskIfIgnored: BigDecimal?,
    val currency: String?,
    val recommendedAction: String,
    val actionInstructions: List<String>?,
    val alternativeActions: List<AlternativeAction>?,
    val requiredRole: String?,
    val keyFactors: List<String>?,
    val tags: List<String>?
)

data class AlertTriggeredEvent(
    val eventId: UUID,
    val vesselId: String,
    val vesselName: String,
    val alertType: String,
    val severity: String,
    val title: String,
    val description: String,
    val triggeredAt: Instant,
    val metricName: String?,
    val metricValue: Double?,
    val thresholdValue: Double?,
    val recommendedAction: String?,
    val tags: List<String>?
)

data class AlternativeAction(
    val title: String,
    val description: String?,
    val estimatedCost: BigDecimal?,
    val estimatedSavings: BigDecimal?,
    val timeframe: String?
)
