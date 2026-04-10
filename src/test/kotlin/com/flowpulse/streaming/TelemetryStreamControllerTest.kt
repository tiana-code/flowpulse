package com.flowpulse.streaming

import app.cash.turbine.test
import com.flowpulse.controller.TelemetryStreamController
import com.flowpulse.streaming.dto.LatestTelemetryValueDtoResponse
import com.flowpulse.streaming.dto.SseStatus
import io.mockk.coEvery
import io.mockk.mockk
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.time.Instant

class TelemetryStreamControllerTest {

    private val queryService = mockk<TelemetryQueryService>()
    private val pollingSseService = TelemetryPollingSseService(queryService)
    private val controller = TelemetryStreamController(pollingSseService)

    @Test
    fun `controller delegates to polling service`() = runTest {
        val telemetryValues = listOf(
            LatestTelemetryValueDtoResponse("SPEED", 12.5, Instant.now().toString())
        )
        coEvery { queryService.getLatestValues("vessel-001", listOf("SPEED")) } returns telemetryValues

        controller.streamTelemetry("vessel-001", "SPEED", 1).test {
            val sseEvent = awaitItem()
            assertEquals("telemetry", sseEvent.event())
            assertEquals(SseStatus.OK, sseEvent.data()?.status)
            assertEquals("SPEED", sseEvent.data()?.data?.first()?.tagCode)
            cancelAndIgnoreRemainingEvents()
        }
    }
}
