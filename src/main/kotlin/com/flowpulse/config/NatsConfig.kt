package com.flowpulse.config

import io.github.oshai.kotlinlogging.KotlinLogging
import io.nats.client.Connection
import io.nats.client.ConnectionListener
import io.nats.client.JetStream
import io.nats.client.JetStreamManagement
import io.nats.client.Nats
import io.nats.client.Options
import io.nats.client.api.RetentionPolicy
import io.nats.client.api.StorageType
import io.nats.client.api.StreamConfiguration
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Duration

private val logger = KotlinLogging.logger {}

@Configuration
@ConditionalOnProperty(name = ["nats.enabled"], havingValue = "true", matchIfMissing = true)
class NatsConfig(
    @Value("\${nats.url:nats://localhost:4222}")
    private val natsUrl: String,
    @Value("\${nats.jetstream.enabled:true}")
    private val jetStreamEnabled: Boolean,
    @Value("\${nats.jetstream.stream-name:FLOWPULSE_TELEMETRY}")
    private val streamName: String,
    @Value("\${nats.jetstream.retention-hours:168}")
    private val retentionHours: Long,
    @Value("\${nats.jetstream.replicas:1}")
    private val replicas: Int,
    @Value("\${nats.jetstream.auto-create-stream:true}")
    private val autoCreateStream: Boolean
) {

    @Bean(destroyMethod = "close")
    fun natsConnection(): Connection {
        logger.info { "Connecting to NATS at $natsUrl" }

        val options = Options.Builder()
            .server(natsUrl)
            .connectionTimeout(Duration.ofSeconds(5))
            .reconnectWait(Duration.ofSeconds(1))
            .maxReconnects(-1)
            .connectionListener { conn, type -> logger.info { "NATS connection event: $type" } }
            .build()

        val connection = Nats.connect(options)
        logger.info { "Connected to NATS server: ${connection.serverInfo.serverId}" }

        if (jetStreamEnabled && autoCreateStream) {
            initializeJetStream(connection)
        }

        return connection
    }

    @Bean
    @ConditionalOnProperty(name = ["nats.jetstream.enabled"], havingValue = "true")
    fun jetStream(connection: Connection): JetStream = connection.jetStream()

    private fun initializeJetStream(connection: Connection) {
        try {
            val jsm: JetStreamManagement = connection.jetStreamManagement()

            val streamConfig = StreamConfiguration.builder()
                .name(streamName)
                .subjects(
                    "flowpulse.telemetry.>",
                    "flowpulse.events.>",
                    "flowpulse.*.telemetry.>",
                    "flowpulse.vessel.>"
                )
                .retentionPolicy(RetentionPolicy.Limits)
                .maxAge(Duration.ofHours(retentionHours))
                .storageType(StorageType.File)
                .replicas(replicas)
                .build()

            try {
                jsm.getStreamInfo(streamName)
                logger.info { "JetStream stream '$streamName' already exists" }
                jsm.updateStream(streamConfig)
                logger.info { "Updated JetStream stream configuration" }
            } catch (notFoundException: Exception) {
                jsm.addStream(streamConfig)
                logger.info { "Created JetStream stream '$streamName' with ${retentionHours}h retention, $replicas replica(s)" }
            }
        } catch (initException: Exception) {
            logger.warn(initException) { "JetStream initialization failed (server may not support JetStream). Falling back to core NATS." }
        }
    }
}
