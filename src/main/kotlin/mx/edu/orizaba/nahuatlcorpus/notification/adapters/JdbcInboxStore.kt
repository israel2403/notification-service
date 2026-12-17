package mx.edu.orizaba.nahuatlcorpus.notification.adapters

import java.sql.ResultSet
import java.sql.Types
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID
import mx.edu.orizaba.nahuatlcorpus.notification.domain.*
import mx.edu.orizaba.nahuatlcorpus.notification.ports.InboxStore
import mx.edu.orizaba.nahuatlcorpus.notification.ports.NotificationSink
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate

class JdbcInboxStore(private val db: JdbcClient, private val transactions: TransactionTemplate) : NotificationSink, InboxStore {
    private val snapshot = TransactionTemplate(requireNotNull(transactions.transactionManager)).apply {
        isolationLevel = TransactionDefinition.ISOLATION_REPEATABLE_READ
        isReadOnly = true
    }

    override fun transaction(block: () -> Unit) = transactions.executeWithoutResult { block() }

    override fun claim(eventId: UUID, dedupKey: String): Boolean {
        val inserted = db.sql("INSERT INTO processed_events VALUES (:id, :key) ON CONFLICT DO NOTHING")
            .param("id", eventId).param("key", dedupKey).update()
        if (inserted == 0) {
            // Keep a receipt for duplicate keys too, even if the inbox item expires.
            db.sql("INSERT INTO processed_events (event_id) VALUES (:id) ON CONFLICT DO NOTHING")
                .param("id", eventId).update()
        }
        return inserted == 1
    }

    override fun remindersEnabled(user: UUID): Boolean =
        db.sql("SELECT reminders_enabled FROM preferences WHERE user_id = :user").param("user", user)
            .query(Boolean::class.javaObjectType).optional().orElse(true)

    override fun setReminders(user: UUID, enabled: Boolean, now: Instant) {
        db.sql("""
            INSERT INTO preferences VALUES (:user, :enabled, :now)
            ON CONFLICT (user_id) DO UPDATE SET reminders_enabled = EXCLUDED.reminders_enabled, updated_at = EXCLUDED.updated_at
        """).param("user", user).param("enabled", enabled).param("now", now.utc()).update()
    }

    override fun insert(request: NotificationRequest, user: UUID, createdAt: Instant, delivery: Delivery, queuePush: Boolean) {
        val notification = UUID.randomUUID()
        val inserted = db.sql("""
            INSERT INTO inbox (id, user_id, rule, dedup_key, title, body, deep_link, created_at, deliver_after, drop_reason)
            VALUES (:id, :user, :rule, :key, :title, :body, :link, :created, :after, :reason)
            ON CONFLICT (dedup_key) DO NOTHING
        """).param("id", notification).param("user", user).param("rule", request.rule.name)
            .param("key", request.dedupKey)
            .param("title", request.title.takeUnless { delivery.dropped }, Types.VARCHAR)
            .param("body", request.body.takeUnless { delivery.dropped }, Types.VARCHAR)
            .param("link", request.deepLink.takeUnless { delivery.dropped }, Types.VARCHAR)
            .param("created", createdAt.utc()).param("after", delivery.after.utc())
            .param("reason", "OPT_OUT".takeIf { delivery.dropped }, Types.VARCHAR).update()
        if (inserted == 1 && queuePush) {
            db.sql("""
                INSERT INTO push_outbox (id, notification_id, user_id, device_id, payload, created_at, deliver_after)
                SELECT gen_random_uuid(), :id, user_id, id,
                    jsonb_build_object('userId', user_id, 'notificationId', CAST(:id AS uuid),
                        'title', CAST(:title AS text), 'body', CAST(:body AS text),
                        'deepLink', CAST(:link AS text), 'deviceToken', token), now(), :after
                FROM devices WHERE user_id = :user
            """).param("id", notification).param("title", request.title).param("body", request.body)
                .param("link", "tepetl://notifications/$notification").param("after", delivery.after.utc())
                .param("user", user).update()
        }
    }

    override fun list(user: UUID, now: Instant, unreadOnly: Boolean, page: PageRequest?): InboxPage =
        requireNotNull(snapshot.execute {
            val totals = visible("""
                SELECT count(*) AS total, count(*) FILTER (WHERE read_at IS NULL) AS unread
                FROM inbox WHERE $VISIBLE
            """, user, now).query { row, _ -> row.getLong("total") to row.getLong("unread") }.single()
            val filter = if (unreadOnly) "AND read_at IS NULL" else ""
            val rows = visible("""
                SELECT * FROM inbox WHERE $VISIBLE $filter
                ORDER BY created_at DESC, id DESC LIMIT :size OFFSET :offset
            """, user, now).param("size", page?.size ?: 500).param("offset", page?.offset ?: 0L)
                .query { row, _ -> row.item() }.list()
            InboxPage(rows, if (unreadOnly) totals.second else totals.first, totals.second)
        })

    override fun markRead(user: UUID, id: UUID, now: Instant): InboxItem? =
        visible("UPDATE inbox SET read_at = coalesce(read_at, :now) WHERE $VISIBLE AND id = :id RETURNING *", user, now)
            .param("id", id).query { row, _ -> row.item() }.optional().orElse(null)

    override fun markAllRead(user: UUID, now: Instant): Int =
        visible("UPDATE inbox SET read_at = :now WHERE $VISIBLE AND read_at IS NULL", user, now).update()

    override fun purge(readBefore: Instant, unreadBefore: Instant): Int = db.sql("""
        DELETE FROM inbox
        WHERE (read_at IS NOT NULL AND created_at < :readBefore)
            OR (read_at IS NULL AND created_at < :unreadBefore)
    """).param("readBefore", readBefore.utc()).param("unreadBefore", unreadBefore.utc()).update()

    private fun visible(sql: String, user: UUID, now: Instant) =
        db.sql(sql).param("user", user).param("now", now.utc())

    private fun ResultSet.item() = InboxItem(
        getObject("id", UUID::class.java), Rule.valueOf(getString("rule")), getString("title"),
        getString("body"), getString("deep_link"), getObject("created_at", OffsetDateTime::class.java).toInstant(),
        getObject("read_at", OffsetDateTime::class.java)?.toInstant(),
    )

    private fun Instant.utc() = atOffset(ZoneOffset.UTC)

    private companion object {
        const val VISIBLE = "user_id = :user AND drop_reason IS NULL AND deliver_after <= :now"
    }
}
