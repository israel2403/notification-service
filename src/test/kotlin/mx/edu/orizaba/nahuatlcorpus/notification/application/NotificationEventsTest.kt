package mx.edu.orizaba.nahuatlcorpus.notification.application

import java.time.Clock
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import kotlin.test.*
import mx.edu.orizaba.nahuatlcorpus.notification.domain.*
import mx.edu.orizaba.nahuatlcorpus.notification.envelope
import mx.edu.orizaba.nahuatlcorpus.notification.ports.NotificationSink
import mx.edu.orizaba.nahuatlcorpus.notification.request
import org.junit.jupiter.api.Test

class NotificationEventsTest {
    private val user = UUID.randomUUID()
    private val night = local(14, 21, 0)

    @Test
    fun quietHourBoundariesInMexicoCity() {
        val morning = local(15, 8, 0)
        for ((receipt, expected) in listOf(
            local(14, 20, 59) to local(14, 20, 59),
            night to morning,
            local(15, 7, 59) to morning,
            morning to morning,
        )) {
            assertEquals(Delivery(expected, false), delivery(Rule.C1, true, receipt, mexicoCity))
        }
    }

    @Test
    fun c5BypassesBothOptOutAndQuietHours() {
        val sink = MemorySink(enabled = false)
        val consumer = events(sink)
        consumer.accept(user.toString(), envelope(request(user, Rule.C5), night))
        assertEquals(Delivery(night, false), sink.deliveries.single())
    }

    @Test
    fun accountNoticesBypassBothOptOutAndQuietHours() {
        val sink = MemorySink(enabled = false)
        events(sink).accept(user.toString(), envelope(request(user, Rule.A1, "device-release"), night))
        assertEquals(Delivery(night, false), sink.deliveries.single())
    }

    @Test
    fun nonC5RecordsAnOptOutDrop() {
        val sink = MemorySink(enabled = false)
        events(sink).accept(user.toString(), envelope(request(user), night))
        assertEquals(Delivery(night, true), sink.deliveries.single())
    }

    @Test
    fun usesTheEventZoneAndTheReceiptTime() {
        val sink = MemorySink()
        val request = request(user).copy(timeZone = "UTC")
        events(sink).accept(user.toString(), envelope(request, night.minusSeconds(86_400)))
        assertEquals(Delivery(Instant.parse("2026-12-15T08:00:00Z"), false), sink.deliveries.single())
    }

    @Test
    fun duplicateEventAndDuplicateBusinessKeyAreBothDropped() {
        val sink = MemorySink()
        val consumer = events(sink)
        val request = request(user)
        val event = UUID.randomUUID()
        val original = envelope(request, night, event)
        consumer.accept(user.toString(), original)
        consumer.accept(user.toString(), original)
        consumer.accept(user.toString(), envelope(request.copy(dedupKey = "different-key"), night, event))
        consumer.accept(user.toString(), envelope(request, night))
        assertEquals(1, sink.deliveries.size)
        assertEquals(Delivery(local(15, 8, 0), false), sink.deliveries.single())
    }

    @Test
    fun rejectsAMismatchedKafkaKeyBeforeClaiming() {
        val sink = MemorySink()
        assertFailsWith<IllegalArgumentException> {
            events(sink).accept(UUID.randomUUID().toString(), envelope(request(user), night))
        }
        assertTrue(sink.deliveries.isEmpty())
    }

    @Test
    fun dispatchUsesTheSamePreferenceAndQuietHourDecisionAsTheInbox() {
        val off = MemorySink(enabled = false)
        val consumer = NotificationEvents(off, Clock.fixed(night, ZoneOffset.UTC), pushEnabled = true)
        consumer.accept(user.toString(), envelope(request(user, Rule.C1, "reminder"), night))
        consumer.accept(user.toString(), envelope(request(user, Rule.C5, "correction"), night))
        assertEquals(listOf(false, true), off.push)

        val enabled = MemorySink()
        NotificationEvents(enabled, Clock.fixed(night, ZoneOffset.UTC), pushEnabled = true)
            .accept(user.toString(), envelope(request(user), night))
        assertEquals(listOf(true), enabled.push)
        assertEquals(local(15, 8, 0), enabled.deliveries.single().after)
    }

    private fun local(day: Int, hour: Int, minute: Int): Instant =
        LocalDate.of(2026, 12, day).atTime(hour, minute).atZone(mexicoCity).toInstant()

    private fun events(sink: NotificationSink) = NotificationEvents(sink, Clock.fixed(night, ZoneOffset.UTC))

    private class MemorySink(private val enabled: Boolean = true) : NotificationSink {
        private val ids = mutableSetOf<UUID>()
        private val keys = mutableSetOf<String>()
        val deliveries = mutableListOf<Delivery>()
        val push = mutableListOf<Boolean>()

        override fun transaction(block: () -> Unit) = block()
        override fun claim(eventId: UUID, dedupKey: String) = ids.add(eventId) && keys.add(dedupKey)
        override fun remindersEnabled(user: UUID) = enabled
        override fun insert(request: NotificationRequest, user: UUID, createdAt: Instant, delivery: Delivery, queuePush: Boolean) {
            deliveries += delivery
            push += queuePush
        }
    }
}
