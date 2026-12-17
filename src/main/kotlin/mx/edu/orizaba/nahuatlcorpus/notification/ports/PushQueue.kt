package mx.edu.orizaba.nahuatlcorpus.notification.ports

import java.time.Instant
import java.util.UUID

data class Device(val id: UUID, val platform: String, val createdAt: Instant, val updatedAt: Instant)

interface DeviceStore {
    fun register(user: UUID, token: String, platform: String, now: Instant): Device
    fun remove(user: UUID, token: String)
}

fun interface PushQueue {
    fun send(payload: String)
}
