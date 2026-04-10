package com.flowpulse.consumer

sealed interface HandleResult {
    data object Processed : HandleResult
    data object Duplicate : HandleResult
    data class Rejected(val reason: String) : HandleResult
    data class RetryLater(val reason: String) : HandleResult
}
