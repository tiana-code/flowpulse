package com.flowpulse.publisher

sealed interface PublishResult {
    data class Persisted(val subject: String, val sequence: Long) : PublishResult
    data class BestEffort(val subject: String) : PublishResult
    data class Failed(val subject: String, val reason: String) : PublishResult
}
