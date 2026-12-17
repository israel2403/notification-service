package mx.edu.orizaba.nahuatlcorpus.notification

import java.time.Instant
import java.util.UUID
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.json.jsonObject
import mx.edu.orizaba.nahuatlcorpus.notification.application.Envelope
import mx.edu.orizaba.nahuatlcorpus.notification.domain.NotificationRequest
import mx.edu.orizaba.nahuatlcorpus.notification.domain.Rule

internal fun request(user: UUID, rule: Rule = Rule.C1, key: String = "$rule:$user:2026-12-14") =
    NotificationRequest(user.toString(), rule, key, "Fixture reminder", "Fixture body", "tepetl://inicio")

internal fun envelope(request: NotificationRequest, at: Instant, eventId: UUID = UUID.randomUUID()) =
    Json.encodeToString(Envelope(eventId.toString(), "NotificationRequested", 1, at.toString(),
        Json.encodeToJsonElement(request).jsonObject))
