package mx.edu.orizaba.nahuatlcorpus.notification.config

import java.time.Clock
import java.time.Duration
import mx.edu.orizaba.nahuatlcorpus.notification.adapters.JdbcInboxStore
import mx.edu.orizaba.nahuatlcorpus.notification.application.Inbox
import mx.edu.orizaba.nahuatlcorpus.notification.application.InboxRetention
import mx.edu.orizaba.nahuatlcorpus.notification.application.NotificationEvents
import mx.edu.orizaba.nahuatlcorpus.notification.ports.InboxStore
import mx.edu.orizaba.nahuatlcorpus.notification.ports.NotificationSink
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.transaction.support.TransactionTemplate

@Configuration(proxyBeanMethods = false)
class InboxConfiguration {
    @Bean fun clock(): Clock = Clock.systemUTC()
    @Bean fun inboxStore(db: JdbcClient, transactions: TransactionTemplate) = JdbcInboxStore(db, transactions)
    @Bean
    fun notificationEvents(sink: NotificationSink, clock: Clock,
        @Value("\${notification.push.enabled}") pushEnabled: Boolean,
    ) = NotificationEvents(sink, clock, pushEnabled)
    @Bean fun inbox(store: InboxStore, clock: Clock) = Inbox(store, clock)

    @Bean
    fun retention(
        store: InboxStore, clock: Clock,
        @Value("\${notification.retention.read-days:90}") readDays: Long,
        @Value("\${notification.retention.unread-days:180}") unreadDays: Long,
    ) = RetentionSchedule(InboxRetention(store, clock, Duration.ofDays(readDays), Duration.ofDays(unreadDays)))
}

class RetentionSchedule(private val retention: InboxRetention) {
    @Scheduled(cron = "\${notification.retention.cron:0 0 3 * * *}", zone = "America/Mexico_City")
    fun purge() {
        try {
            retention.purge()
        } catch (error: Exception) {
            log.warn("Inbox retention failed: error={}", error.javaClass.name)
        }
    }

    private companion object { val log = LoggerFactory.getLogger(RetentionSchedule::class.java) }
}
