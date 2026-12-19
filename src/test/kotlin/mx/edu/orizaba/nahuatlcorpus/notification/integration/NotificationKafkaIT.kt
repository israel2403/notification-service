package mx.edu.orizaba.nahuatlcorpus.notification.integration

import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID
import kotlin.test.*
import mx.edu.orizaba.nahuatlcorpus.notification.adapters.JdbcInboxStore
import mx.edu.orizaba.nahuatlcorpus.notification.adapters.KafkaNotificationConsumer
import mx.edu.orizaba.nahuatlcorpus.notification.application.NotificationEvents
import mx.edu.orizaba.nahuatlcorpus.notification.config.notificationTopics
import mx.edu.orizaba.nahuatlcorpus.notification.domain.Rule
import mx.edu.orizaba.nahuatlcorpus.notification.envelope
import mx.edu.orizaba.nahuatlcorpus.notification.request
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DataSourceTransactionManager
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer

class NotificationKafkaIT {
    @Test
    fun replaysRealKafkaEnvelopesAndAppliesQuietHoursAndOptOut() {
        PostgreSQLContainer("postgres:17-alpine").use { postgres ->
            KafkaContainer("apache/kafka:4.0.0").use { kafka ->
                postgres.start()
                kafka.start()
                verify(postgres, kafka.bootstrapServers)
            }
        }
    }

    private fun verify(postgres: PostgreSQLContainer, bootstrap: String) {
        val url = postgres.jdbcUrl
        val separator = if ('?' in url) "&" else "?"
        val source = DriverManagerDataSource("${url}${separator}currentSchema=notification_service", postgres.username, postgres.password)
        Flyway.configure().dataSource(source).schemas("notification_service").defaultSchema("notification_service").load().migrate()
        val db = JdbcClient.create(source)
        val store = JdbcInboxStore(db, TransactionTemplate(DataSourceTransactionManager(source)))
        val night = Instant.parse("2026-12-15T03:00:00Z")
        val morning = Instant.parse("2026-12-15T14:00:00Z")
        val consumer = NotificationEvents(store, Clock.fixed(night, ZoneOffset.UTC))
        val user = UUID.randomUUID()
        val optedOut = UUID.randomUUID()
        store.setReminders(optedOut, false, night)
        val request = request(user)
        val replayed = envelope(request, night)
        val topic = notificationTopics.single()
        val config = mapOf("bootstrap.servers" to bootstrap)
        Admin.create(config).use { it.createTopics(listOf(NewTopic(topic, 1, 1.toShort()))).all().get() }
        val records = listOf(
            user to replayed,
            user to replayed,
            user to envelope(request, night),
            optedOut to envelope(request(optedOut), night),
            optedOut to envelope(request(optedOut, Rule.C5), night),
            optedOut to envelope(request(optedOut, Rule.A1, "device-release"), night),
        )
        KafkaProducer(config, StringSerializer(), StringSerializer()).use { producer ->
            records.forEach { (id, message) -> producer.send(ProducerRecord(topic, id.toString(), message)).get() }
        }
        fun replay(group: String) {
            val kafka = KafkaConsumer(config + mapOf("group.id" to group, "auto.offset.reset" to "earliest",
                "enable.auto.commit" to false, "max.poll.records" to 1), StringDeserializer(), StringDeserializer())
            KafkaNotificationConsumer(kafka, notificationTopics, consumer, 50).use { adapter ->
                val deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos()
                var committed = 0L
                while (committed < records.size && System.nanoTime() < deadline) {
                    adapter.poll()
                    if (kafka.assignment().isNotEmpty()) {
                        committed = kafka.committed(kafka.assignment()).values.sumOf { it?.offset() ?: 0 }
                    }
                }
                assertEquals(records.size.toLong(), committed)
            }
        }
        replay("notifier-first")
        replay("notifier-replay")
        assertEquals(5L, db.sql("SELECT count(*) FROM processed_events").query(Long::class.javaObjectType).single())
        assertEquals(1L, db.sql("SELECT count(*) FROM inbox WHERE dedup_key = :key").param("key", request.dedupKey)
            .query(Long::class.javaObjectType).single())
        assertEquals(1L, db.sql("SELECT count(*) FROM inbox WHERE drop_reason = 'OPT_OUT' AND body IS NULL")
            .query(Long::class.javaObjectType).single())
        assertEquals(0L, store.list(user, morning.minusSeconds(1), false, null).unread)
        assertEquals(1L, store.list(user, morning, false, null).unread)
        assertEquals(setOf(Rule.C5, Rule.A1), store.list(optedOut, night, false, null).items.map { it.rule }.toSet())
        assertEquals(2L, store.list(optedOut, morning, false, null).unread)

        // Retention removes inbox rows while preserving deduplication receipts.
        assertEquals(4, store.purge(morning, morning))
        consumer.accept(user.toString(), envelope(request, night))
        assertTrue(store.list(user, morning, false, null).items.isEmpty())
    }
}
