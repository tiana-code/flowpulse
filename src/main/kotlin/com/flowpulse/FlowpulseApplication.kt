package com.flowpulse

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class FlowpulseApplication

fun main(args: Array<String>) {
    runApplication<FlowpulseApplication>(*args)
}
