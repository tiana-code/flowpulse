package com.flowpulse.consumer

import com.flowpulse.events.TelemetryEvent

interface TelemetryEventHandler {
    suspend fun handle(event: TelemetryEvent): HandleResult
}
