package mx.edu.orizaba.nahuatlcorpus.notification.adapters

import java.time.Duration
import mx.edu.orizaba.nahuatlcorpus.notification.application.NotificationEvents
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.slf4j.LoggerFactory

class KafkaNotificationConsumer(
    private val consumer: Consumer<String, String>,
    topics: List<String>,
    private val events: NotificationEvents,
    private val retryMs: Long,
) : AutoCloseable {
    private val retryAt = mutableMapOf<TopicPartition, Long>()

    init {
        consumer.subscribe(topics, object : ConsumerRebalanceListener {
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                retryAt.keys.removeAll(partitions.toSet())
            }

            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) = Unit
        })
    }

    @Synchronized
    fun poll() {
        try {
            val ready = retryAt.filterValues { it - System.nanoTime() <= 0 }.keys
            if (ready.isNotEmpty()) {
                consumer.resume(ready)
                retryAt.keys.removeAll(ready)
            }
            for (record in consumer.poll(Duration.ofMillis(500))) process(record)
        } catch (error: Exception) {
            log.warn("Kafka notification poll failed: error={}", error.javaClass.name)
        }
    }

    private fun process(record: ConsumerRecord<String, String>) {
        val partition = TopicPartition(record.topic(), record.partition())
        // The production consumer polls at most one record, but never process later offsets
        // from a partition once a record on it has failed.
        if (partition in retryAt) return

        try {
            events.accept(record.key(), record.value())
            consumer.commitSync(mapOf(partition to OffsetAndMetadata(record.offset() + 1)), Duration.ofSeconds(5))
        } catch (error: Exception) {
            // The exception type only: messages can quote the payload.
            log.warn("Kafka notification failed: topic={} partition={} offset={} error={}",
                record.topic(), record.partition(), record.offset(), error.javaClass.name)
            if (partition in consumer.assignment()) {
                consumer.seek(partition, record.offset())
                consumer.pause(setOf(partition))
                retryAt[partition] = System.nanoTime() + Duration.ofMillis(retryMs).toNanos()
            }
        }
    }

    @Synchronized
    override fun close() = consumer.close(Duration.ofSeconds(5))

    private companion object {
        val log = LoggerFactory.getLogger(KafkaNotificationConsumer::class.java)
    }
}
