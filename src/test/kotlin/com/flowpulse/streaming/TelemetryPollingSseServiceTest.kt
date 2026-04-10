package com.flowpulse.streaming

import app.cash.turbine.test
import com.flowpulse.streaming.dto.AggregatedMetricsDtoResponse
import com.flowpulse.streaming.dto.LatestTelemetryValueDtoResponse
import com.flowpulse.streaming.dto.SseStatus
import com.flowpulse.streaming.dto.TagAggregationDto
import io.mockk.coEvery
import io.mockk.mockk
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Instant

class TelemetryPollingSseServiceTest {

    private val queryService = mockk<TelemetryQueryService>()
    private val pollingSseService = TelemetryPollingSseService(queryService)

    @Test
    fun `pollLatestValuesAsSse emits OK payload with telemetry data`() = runTest {
        val telemetryValues = listOf(
            LatestTelemetryValueDtoResponse("SPEED", 12.5, Instant.now().toString()),
            LatestTelemetryValueDtoResponse("FUEL", 8.2, Instant.now().toString())
        )

        coEvery { queryService.getLatestValues("vessel-001", listOf("SPEED", "FUEL")) } returns telemetryValues

        pollingSseService.pollLatestValuesAsSse("vessel-001", "SPEED,FUEL", 1).test {
            val sseEvent = awaitItem()
            assertEquals("telemetry", sseEvent.event())
            assertEquals(SseStatus.OK, sseEvent.data()?.status)
            assertEquals(2, sseEvent.data()?.data?.size)
            assertNull(sseEvent.data()?.error)
            cancelAndIgnoreRemainingEvents()
        }
    }

    @Test
    fun `pollLatestValuesAsSse emits ERROR payload when service throws`() = runTest {
        coEvery {
            queryService.getLatestValues(any(), any())
        } throws RuntimeException("DB unavailable")

        pollingSseService.pollLatestValuesAsSse("vessel-002", "SPEED", 1).test {
            val sseEvent = awaitItem()
            assertEquals("error", sseEvent.event())
            assertEquals(SseStatus.ERROR, sseEvent.data()?.status)
            assertNull(sseEvent.data()?.data)
            assertNotNull(sseEvent.data()?.error)
            cancelAndIgnoreRemainingEvents()
        }
    }

    @Test
    fun `pollAggregatedMetricsAsSse emits OK payload with aggregated data`() = runTest {
        val aggregatedMetrics = AggregatedMetricsDtoResponse(
            aggregatedByTag = mapOf(
                "SPEED" to TagAggregationDto(min = 0.0, max = 20.0, avg = 12.0, count = 100)
            ),
            byVessel = mapOf("vessel-001" to mapOf("SPEED" to 12.5)),
            vesselCount = 1,
            timestamp = System.currentTimeMillis()
        )

        coEvery { queryService.getAggregatedMetrics(null, listOf("SPEED")) } returns aggregatedMetrics

        pollingSseService.pollAggregatedMetricsAsSse(null, "SPEED", 5).test {
            val sseEvent = awaitItem()
            assertEquals("aggregated-metrics", sseEvent.event())
            assertEquals(SseStatus.OK, sseEvent.data()?.status)
            assertEquals(1, sseEvent.data()?.data?.vesselCount)
            cancelAndIgnoreRemainingEvents()
        }
    }

    @Test
    fun `throws on invalid intervalSeconds`() {
        assertThrows<IllegalArgumentException> {
            pollingSseService.pollLatestValuesAsSse("vessel-001", "SPEED", 0)
        }
        assertThrows<IllegalArgumentException> {
            pollingSseService.pollLatestValuesAsSse("vessel-001", "SPEED", 120)
        }
    }

    @Test
    fun `throws on empty tag codes after parsing`() {
        assertThrows<IllegalArgumentException> {
            pollingSseService.pollLatestValuesAsSse("vessel-001", ", , ,", 1)
        }
    }

    @Test
    fun `emits heartbeat when data unchanged`() = runTest {
        val unchangingValues = listOf(
            LatestTelemetryValueDtoResponse("SPEED", 12.5, "2026-01-01T00:00:00Z")
        )

        coEvery { queryService.getLatestValues("vessel-001", listOf("SPEED")) } returns unchangingValues

        pollingSseService.pollLatestValuesAsSse("vessel-001", "SPEED", 1).test {
            val firstEvent = awaitItem()
            assertEquals("telemetry", firstEvent.event())

            val secondEvent = awaitItem()
            assertEquals("heartbeat", secondEvent.event())

            cancelAndIgnoreRemainingEvents()
        }
    }
}
