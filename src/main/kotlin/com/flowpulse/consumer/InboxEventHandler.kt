package com.flowpulse.consumer

import com.flowpulse.events.AlertTriggeredEvent
import com.flowpulse.events.DecisionRecommendationEvent
import com.flowpulse.events.FleetIntelAnomalyEvent
import com.flowpulse.events.FleetIntelInsightEvent

interface InboxEventHandler {
    suspend fun handleAnomaly(event: FleetIntelAnomalyEvent): HandleResult
    suspend fun handleInsight(event: FleetIntelInsightEvent): HandleResult
    suspend fun handleRecommendation(event: DecisionRecommendationEvent): HandleResult
    suspend fun handleAlert(event: AlertTriggeredEvent): HandleResult
}
