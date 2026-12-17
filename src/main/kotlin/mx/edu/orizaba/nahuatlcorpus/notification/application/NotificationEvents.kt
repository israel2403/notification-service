package mx.edu.orizaba.nahuatlcorpus.notification.application

import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.util.UUID
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.decodeFromJsonElement
import mx.edu.orizaba.nahuatlcorpus.notification.domain.NotificationRequest
import mx.edu.orizaba.nahuatlcorpus.notification.domain.delivery
import mx.edu.orizaba.nahuatlcorpus.notification.domain.mexicoCity
import mx.edu.orizaba.nahuatlcorpus.notification.ports.NotificationSink

@Serializable
data class Envelope(val eventId: String, val type: String, val version: Int, val occurredAt: String, val data: JsonObject)

class NotificationEvents(
    private val sink: NotificationSink,
    private val clock: Clock,
    private val pushEnabled: Boolean = false,
) {
    fun accept(key: String, value: String) {
        val envelope = json.decodeFromString<Envelope>(value)
        if (envelope.type != "NotificationRequested") return
        require(envelope.version == 1)
        val eventId = UUID.fromString(envelope.eventId)
        val createdAt = Instant.parse(envelope.occurredAt)
        val request = json.decodeFromJsonElement<NotificationRequest>(envelope.data)
        val id = UUID.fromString(request.userId)
        require(id.toString() == key && request.dedupKey.isNotBlank())
        val zone = request.timeZone?.let(ZoneId::of) ?: mexicoCity
        val now = clock.instant()
        sink.transaction {
            if (sink.claim(eventId, request.dedupKey)) {
                val delivery = delivery(request.rule, sink.remindersEnabled(id), now, zone)
                sink.insert(request, id, createdAt, delivery, queuePush = pushEnabled && !delivery.dropped)
            }
        }
    }

    private companion object { val json = Json { ignoreUnknownKeys = true } }
}
