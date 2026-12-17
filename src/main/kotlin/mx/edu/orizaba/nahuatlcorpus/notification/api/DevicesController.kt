package mx.edu.orizaba.nahuatlcorpus.notification.api

import jakarta.servlet.http.HttpServletRequest
import java.time.Clock
import java.util.UUID
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.json.put
import mx.edu.orizaba.nahuatlcorpus.notification.ports.DeviceStore
import mx.edu.orizaba.nahuatlcorpus.shared.jsonapi.*
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.*

@RestController
@RequestMapping("/api/v1/devices/current")
class DevicesController(private val devices: DeviceStore, private val clock: Clock) {
    @PutMapping
    fun register(@AuthenticationPrincipal jwt: Jwt, request: HttpServletRequest): ResponseEntity<String> {
        val fields = request.attributes("devices", null, setOf("token", "platform"))
        val token = fields.validated("token") { it.length in 1..4096 && '\u0000' !in it }
        val platform = fields.validated("platform") { it == "android" }
        val device = devices.register(UUID.fromString(jwt.subject), token, platform, clock.instant())
        val resource = ResourceObject("devices", device.id.toString(), buildJsonObject {
            put("platform", device.platform)
            put("createdAt", device.createdAt.toString())
            put("updatedAt", device.updatedAt.toString())
        })
        val document = JsonApiDocument(data = JsonApiJson.encodeToJsonElement(resource))
        return ResponseEntity.ok().contentType(jsonApiMedia).header("Cache-Control", "no-store")
            .header("Vary", "Accept").body(JsonApiJson.encodeToString(document))
    }

    @DeleteMapping
    fun remove(@AuthenticationPrincipal jwt: Jwt, request: HttpServletRequest): ResponseEntity<Void> {
        val fields = request.attributes("devices", null, setOf("token"))
        val token = fields.validated("token") { it.length in 1..4096 && '\u0000' !in it }
        devices.remove(UUID.fromString(jwt.subject), token)
        return ResponseEntity.noContent().build()
    }

    private fun JsonObject.validated(field: String, valid: (String) -> Boolean): String {
        val source = ErrorSource(pointer = "/data/attributes/$field")
        val value = get(field) ?: reject(ErrorCode.REQUIRED_FIELD, source)
        val string = value.stringValue() ?: reject(ErrorCode.INVALID_TYPE, source)
        return string.takeIf(valid) ?: reject(ErrorCode.INVALID_VALUE, source)
    }
}
