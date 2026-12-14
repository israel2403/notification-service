package mx.edu.orizaba.nahuatlcorpus.notification.config

import mx.edu.orizaba.nahuatlcorpus.notification.adapters.KafkaNotificationConsumer
import mx.edu.orizaba.nahuatlcorpus.notification.application.NotificationEvents
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.scheduling.annotation.Scheduled

@ConfigurationProperties("notification.kafka")
class KafkaNotificationProperties(
    val bootstrap: String,
    val username: String,
    val password: String,
    val caPath: String,
    val retryMs: Long = 2_000,
) {
    init {
        require(listOf(bootstrap, username, password, caPath).none(String::isBlank))
        require(retryMs in 1..300_000)
    }
}

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "notification.kafka", name = ["enabled"], havingValue = "true")
@EnableConfigurationProperties(KafkaNotificationProperties::class)
class KafkaConsumerConfiguration {
    @Bean(destroyMethod = "close")
    fun kafkaNotificationConsumer(properties: KafkaNotificationProperties, events: NotificationEvents):
        KafkaNotificationConsumer {
        val consumer = KafkaConsumer(
            properties.connection() + mapOf(
                "group.id" to "notifier",
                "auto.offset.reset" to "earliest",
                "enable.auto.commit" to false,
                "isolation.level" to "read_committed",
                "max.poll.records" to 1,
            ), StringDeserializer(), StringDeserializer(),
        )
        return KafkaNotificationConsumer(consumer, notificationTopics, events, properties.retryMs)
    }

    @Bean
    fun kafkaConsumerSchedule(consumer: KafkaNotificationConsumer) = KafkaConsumerSchedule(consumer)
}

class KafkaConsumerSchedule(private val consumer: KafkaNotificationConsumer) {
    @Scheduled(fixedDelayString = "\${notification.kafka.interval:100ms}")
    fun poll() = consumer.poll()
}

internal fun KafkaNotificationProperties.connection(): Map<String, Any> = mapOf(
    "bootstrap.servers" to bootstrap,
    "security.protocol" to "SASL_SSL",
    "sasl.mechanism" to "SCRAM-SHA-512",
    "sasl.jaas.config" to scramLogin(username, password),
    "ssl.truststore.type" to "PEM",
    "ssl.truststore.location" to caPath,
)

private fun scramLogin(username: String, password: String): String {
    fun quote(value: String) = "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
    return "org.apache.kafka.common.security.scram.ScramLoginModule required " +
        "username=${quote(username)} password=${quote(password)};"
}

internal val notificationTopics = listOf("notifications.requested")
