package mx.edu.orizaba.nahuatlcorpus.notification.ports

import java.time.Instant
import java.util.UUID
import mx.edu.orizaba.nahuatlcorpus.notification.domain.*

interface NotificationSink {
    fun transaction(block: () -> Unit)
    fun claim(eventId: UUID, dedupKey: String): Boolean
    fun remindersEnabled(user: UUID): Boolean
    fun insert(request: NotificationRequest, user: UUID, createdAt: Instant, delivery: Delivery, queuePush: Boolean)
}

interface InboxStore {
    fun list(user: UUID, now: Instant, unreadOnly: Boolean, page: PageRequest?): InboxPage
    fun markRead(user: UUID, id: UUID, now: Instant): InboxItem?
    fun markAllRead(user: UUID, now: Instant): Int
    fun remindersEnabled(user: UUID): Boolean
    fun setReminders(user: UUID, enabled: Boolean, now: Instant)
    fun purge(readBefore: Instant, unreadBefore: Instant): Int
}
