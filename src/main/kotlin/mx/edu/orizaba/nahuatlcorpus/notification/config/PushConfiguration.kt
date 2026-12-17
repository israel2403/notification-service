package mx.edu.orizaba.nahuatlcorpus.notification.config

import java.net.URI
import java.time.Duration
import mx.edu.orizaba.nahuatlcorpus.notification.adapters.JdbcDeviceStore
import mx.edu.orizaba.nahuatlcorpus.notification.adapters.PushRelay
import mx.edu.orizaba.nahuatlcorpus.notification.ports.PushQueue
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.transaction.support.TransactionTemplate
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.sqs.SqsClient

@Configuration(proxyBeanMethods = false)
class PushConfiguration {
    @Bean fun deviceStore(db: JdbcClient) = JdbcDeviceStore(db)

    @Bean
    @ConditionalOnProperty(name = ["notification.push.enabled"], havingValue = "true")
    fun sqsClient(
        @Value("\${notification.push.endpoint}") endpoint: String,
        @Value("\${notification.push.region}") region: String,
        @Value("\${notification.push.access-key}") access: String,
        @Value("\${notification.push.secret-key}") secret: String,
    ): SqsClient = SqsClient.builder().region(Region.of(region))
        .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(access, secret)))
        .overrideConfiguration { it.apiCallTimeout(Duration.ofSeconds(2)) }
        .apply { if (endpoint.isNotBlank()) endpointOverride(URI.create(endpoint)) }
        .build()

    @Bean
    @ConditionalOnProperty(name = ["notification.push.enabled"], havingValue = "true")
    fun pushQueue(client: SqsClient, @Value("\${notification.push.queue-url}") url: String): PushQueue {
        require(url.isNotBlank()) { "SQS queue URL is required when push is enabled" }
        return PushQueue { payload -> client.sendMessage { it.queueUrl(url).messageBody(payload) } }
    }

    @Bean
    @ConditionalOnProperty(name = ["notification.push.enabled"], havingValue = "true")
    fun pushRelay(db: JdbcClient, transactions: TransactionTemplate, queue: PushQueue) =
        PushRelay(db, transactions, queue)
}
