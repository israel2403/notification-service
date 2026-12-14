package mx.edu.orizaba.nahuatlcorpus.notification.api

import jakarta.servlet.http.HttpServletRequest
import java.util.UUID
import kotlinx.serialization.json.*
import mx.edu.orizaba.nahuatlcorpus.notification.application.Inbox
import mx.edu.orizaba.nahuatlcorpus.notification.domain.InboxItem
import mx.edu.orizaba.nahuatlcorpus.shared.jsonapi.*
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.*

@RestController
class InboxController(private val inbox: Inbox) {
    @GetMapping("/api/v1/notifications")
    fun list(@AuthenticationPrincipal jwt: Jwt, request: HttpServletRequest): ResponseEntity<String> {
        request.accepts()
        val (unreadOnly, page) = request.inboxQuery()
        val result = inbox.list(jwt.user(), unreadOnly, page)
        val meta = buildJsonObject {
            put("unread", result.unread)
            if (page != null) putJsonObject("page") {
                put("number", page.number)
                put("size", page.size)
                put("total", result.total)
                put("totalPages", if (result.total == 0L) 0L else (result.total - 1) / page.size + 1)
            }
        }
        return json(JsonApiDocument(data = JsonApiJson.encodeToJsonElement(result.items.map { it.resource() }), meta = meta))
    }

    @PatchMapping("/api/v1/notifications/{id}")
    fun read(@PathVariable("id") id: String, @AuthenticationPrincipal jwt: Jwt, request: HttpServletRequest): ResponseEntity<String> {
        val uuid = runCatching { UUID.fromString(id) }.getOrNull()?.takeIf { it.toString() == id.lowercase() }
            ?: reject(ErrorCode.RESOURCE_NOT_FOUND)
        if (!request.booleanAttribute("notifications", uuid.toString(), "read"))
            reject(ErrorCode.INVALID_VALUE, ErrorSource(pointer = "/data/attributes/read"))
        val item = inbox.markRead(jwt.user(), uuid) ?: reject(ErrorCode.RESOURCE_NOT_FOUND)
        return json(JsonApiDocument(data = JsonApiJson.encodeToJsonElement(item.resource())))
    }

    @PostMapping("/api/v1/notifications/read-all")
    fun readAll(@AuthenticationPrincipal jwt: Jwt, request: HttpServletRequest): ResponseEntity<String> {
        request.accepts()
        request.query()
        val updated = inbox.markAllRead(jwt.user())
        return json(JsonApiDocument(meta = buildJsonObject { put("updated", updated) }))
    }

    @GetMapping("/api/v1/notification-preferences/me")
    fun preferences(@AuthenticationPrincipal jwt: Jwt, request: HttpServletRequest): ResponseEntity<String> {
        request.accepts()
        request.query()
        val user = jwt.user()
        return preferences(user, inbox.remindersEnabled(user))
    }

    @PatchMapping("/api/v1/notification-preferences/me")
    fun changePreferences(@AuthenticationPrincipal jwt: Jwt, request: HttpServletRequest): ResponseEntity<String> {
        val user = jwt.user()
        val enabled = request.booleanAttribute("notification-preferences", user.toString(), "remindersEnabled")
        inbox.setReminders(user, enabled)
        return preferences(user, enabled)
    }

    private fun preferences(user: UUID, enabled: Boolean): ResponseEntity<String> {
        val resource = ResourceObject("notification-preferences", user.toString(),
            buildJsonObject { put("remindersEnabled", enabled) })
        return json(JsonApiDocument(data = JsonApiJson.encodeToJsonElement(resource)))
    }

    private fun InboxItem.resource() = ResourceObject("notifications", id.toString(), buildJsonObject {
        put("rule", rule.name)
        put("title", title)
        put("body", body)
        put("deepLink", deepLink)
        put("createdAt", createdAt.toString())
        put("read", readAt != null)
        put("readAt", readAt?.toString())
    })

    private fun Jwt.user() = UUID.fromString(subject)
    private fun json(document: JsonApiDocument) =
        ResponseEntity.ok().contentType(jsonApiMedia).header("Cache-Control", "no-store").header("Vary", "Accept")
            .body(JsonApiJson.encodeToString(document))
}
