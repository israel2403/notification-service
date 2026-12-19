package mx.edu.orizaba.nahuatlcorpus.notification.domain

import java.time.Instant
import java.time.LocalTime
import java.time.ZoneId
import java.util.UUID
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject
import mx.edu.orizaba.nahuatlcorpus.shared.jsonapi.ErrorCode
import mx.edu.orizaba.nahuatlcorpus.shared.jsonapi.ErrorSource

val mexicoCity: ZoneId = ZoneId.of("America/Mexico_City")

/** C5 (correction requested) and A1 (account notice, from identity) are always delivered at once. */
enum class Rule { C1, C2, C3, C4, C5, S1, S2, S3, A1;
    val immediate: Boolean get() = this == C5 || this == A1
}

@Serializable
data class NotificationRequest(
    val userId: String,
    val rule: Rule,
    val dedupKey: String,
    val title: String,
    val body: String,
    val deepLink: String,
    val timeZone: String? = null,
)

data class Delivery(val after: Instant, val dropped: Boolean)

fun delivery(rule: Rule, enabled: Boolean, receivedAt: Instant, zone: ZoneId): Delivery {
    if (rule.immediate) return Delivery(receivedAt, false)
    if (!enabled) return Delivery(receivedAt, true)
    val local = receivedAt.atZone(zone)
    val time = local.toLocalTime()
    val date = local.toLocalDate()
    val morning = LocalTime.of(8, 0)
    val night = LocalTime.of(21, 0)
    val deliverAfter = when {
        time >= night -> date.plusDays(1).atTime(morning).atZone(zone).toInstant()
        time < morning -> date.atTime(morning).atZone(zone).toInstant()
        else -> receivedAt
    }
    return Delivery(deliverAfter, false)
}

data class InboxItem(
    val id: UUID, val rule: Rule, val title: String, val body: String, val deepLink: String,
    val createdAt: Instant, val readAt: Instant?,
)

data class PageRequest(val number: Int, val size: Int) {
    val offset: Long get() = (number - 1L) * size
}

data class InboxPage(val items: List<InboxItem>, val total: Long, val unread: Long)
data class Problem(val code: ErrorCode, val source: ErrorSource? = null, val meta: JsonObject? = null)
