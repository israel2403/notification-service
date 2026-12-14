package mx.edu.orizaba.nahuatlcorpus.notification.application

import java.time.Clock
import java.time.Duration
import java.util.UUID
import mx.edu.orizaba.nahuatlcorpus.notification.domain.PageRequest
import mx.edu.orizaba.nahuatlcorpus.notification.ports.InboxStore

class Inbox(private val store: InboxStore, private val clock: Clock) {
    fun list(user: UUID, unreadOnly: Boolean, page: PageRequest?) = store.list(user, clock.instant(), unreadOnly, page)
    fun markRead(user: UUID, id: UUID) = store.markRead(user, id, clock.instant())
    fun markAllRead(user: UUID) = store.markAllRead(user, clock.instant())
    fun remindersEnabled(user: UUID) = store.remindersEnabled(user)
    fun setReminders(user: UUID, enabled: Boolean) = store.setReminders(user, enabled, clock.instant())
}

class InboxRetention(
    private val store: InboxStore, private val clock: Clock, private val readAge: Duration, private val unreadAge: Duration,
) {
    init {
        require(readAge > Duration.ZERO && unreadAge > Duration.ZERO)
    }

    fun purge(): Int {
        val now = clock.instant()
        return store.purge(now.minus(readAge), now.minus(unreadAge))
    }
}
