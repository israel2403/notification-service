package mx.edu.orizaba.nahuatlcorpus.notification.adapters

import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID
import mx.edu.orizaba.nahuatlcorpus.notification.ports.Device
import mx.edu.orizaba.nahuatlcorpus.notification.ports.DeviceStore
import mx.edu.orizaba.nahuatlcorpus.notification.ports.PushQueue
import org.slf4j.LoggerFactory
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.transaction.support.TransactionTemplate

class JdbcDeviceStore(private val db: JdbcClient) : DeviceStore {
    override fun register(user: UUID, token: String, platform: String, now: Instant): Device = db.sql("""
        INSERT INTO devices (id, user_id, token, platform, created_at, updated_at)
        VALUES (:id, :user, :token, :platform, :now, :now)
        ON CONFLICT (token) DO UPDATE SET
            id = CASE WHEN devices.user_id = excluded.user_id THEN devices.id ELSE excluded.id END,
            user_id = excluded.user_id, platform = excluded.platform, updated_at = excluded.updated_at,
            created_at = CASE WHEN devices.user_id = excluded.user_id THEN devices.created_at ELSE excluded.created_at END
        RETURNING id, platform, created_at, updated_at
    """).param("id", UUID.randomUUID()).param("user", user).param("token", token).param("platform", platform)
        .param("now", now.atOffset(ZoneOffset.UTC)).query { row, _ ->
            Device(row.getObject("id", UUID::class.java), row.getString("platform"),
                row.getObject("created_at", OffsetDateTime::class.java).toInstant(),
                row.getObject("updated_at", OffsetDateTime::class.java).toInstant())
        }.single()

    override fun remove(user: UUID, token: String) {
        db.sql("DELETE FROM devices WHERE user_id = :user AND token = :token")
            .param("user", user).param("token", token).update()
    }
}

class PushRelay(
    private val db: JdbcClient,
    private val transactions: TransactionTemplate,
    private val queue: PushQueue,
) {
    @Scheduled(fixedDelayString = "\${notification.push.relay-delay-ms:5000}")
    fun relay() {
        try {
            transactions.executeWithoutResult {
                db.sql("""
                    SELECT id FROM push_outbox
                    WHERE sent_at IS NULL AND attempts < 5 AND deliver_after <= now()
                    ORDER BY deliver_after, id LIMIT 10 FOR UPDATE SKIP LOCKED
                """).query(UUID::class.java).list().filterNotNull().forEach(::send)
            }
        } catch (error: Exception) {
            log.warn("Push relay failed: error={}", error.javaClass.simpleName)
        }
    }

    private fun send(id: UUID) {
        // Exclude device registrations removed or transferred since the notification was queued.
        val payload = db.sql("""
            SELECT o.payload::text FROM push_outbox o JOIN devices d
                ON d.id = o.device_id AND d.user_id = o.user_id
            WHERE o.id = :id FOR SHARE OF d
        """).param("id", id).query(String::class.java).optional().orElse(null)
        if (payload == null) {
            db.sql("DELETE FROM push_outbox WHERE id = :id").param("id", id).update()
            return
        }
        try {
            queue.send(payload)
        } catch (error: Exception) {
            log.warn("Push delivery failed: error={}", error.javaClass.simpleName)
            db.sql("UPDATE push_outbox SET attempts = attempts + 1 WHERE id = :id").param("id", id).update()
            return
        }
        db.sql("UPDATE push_outbox SET sent_at = now() WHERE id = :id").param("id", id).update()
    }

    private companion object { val log = LoggerFactory.getLogger(PushRelay::class.java) }
}
