package mx.edu.orizaba.nahuatlcorpus.notification.api

import jakarta.servlet.http.HttpServletRequest
import java.util.Collections
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.*
import mx.edu.orizaba.nahuatlcorpus.notification.domain.PageRequest
import mx.edu.orizaba.nahuatlcorpus.shared.jsonapi.*
import org.springframework.http.MediaType

internal val jsonApiMedia = MediaType.parseMediaType(JSON_API_MEDIA_TYPE)
internal fun HttpServletRequest.accepts(target: MediaType = jsonApiMedia) {
    val header = Collections.list(getHeaders("Accept")).joinToString(",")
    if (header.isBlank()) return
    val ranges = try {
        MediaType.parseMediaTypes(header)
    } catch (_: IllegalArgumentException) {
        reject(ErrorCode.NOT_ACCEPTABLE)
    }
    val candidates = ranges.filter {
        it.includes(target) && it.parameters.keys.all { param -> param == "q" || (target == jsonApiMedia && param == "profile") }
    }
    if (target == jsonApiMedia && ranges.any { it.type == target.type && it.subtype == target.subtype } &&
        candidates.none { it.type == target.type && it.subtype == target.subtype }
    ) reject(ErrorCode.NOT_ACCEPTABLE)
    val preferred = candidates.maxWithOrNull(compareBy<MediaType> {
        if (it.isWildcardType) 0 else if (it.subtype == "*") 1 else if (it.isWildcardSubtype) 2 else 3
    }.thenBy { it.qualityValue })
    if (preferred == null || preferred.qualityValue <= 0) reject(ErrorCode.NOT_ACCEPTABLE)
}

internal fun HttpServletRequest.requireBodyType(expected: MediaType) {
    val type = try {
        MediaType.parseMediaType(contentType.orEmpty())
    } catch (_: IllegalArgumentException) {
        reject(ErrorCode.UNSUPPORTED_MEDIA_TYPE)
    }
    if (type.type != expected.type || type.subtype != expected.subtype ||
        type.parameters.keys.any { it != "profile" || expected != jsonApiMedia }
    ) reject(ErrorCode.UNSUPPORTED_MEDIA_TYPE)
}

internal fun HttpServletRequest.query(vararg allowed: String) {
    parameterMap.entries.forEach { (name, values) ->
        val safe = name.takeIf { it.matches(Regex("[a-zA-Z0-9_.\\[\\]-]{1,64}")) }
        if (name !in allowed) reject(ErrorCode.UNSUPPORTED_QUERY_PARAMETER, ErrorSource(parameter = safe))
        if (values.size != 1) reject(ErrorCode.INVALID_VALUE, ErrorSource(parameter = safe))
    }
}

private fun badParameter(name: String): Nothing = reject(ErrorCode.INVALID_VALUE, ErrorSource(parameter = name))

internal fun HttpServletRequest.inboxQuery(): Pair<Boolean, PageRequest?> {
    query("filter[read]", "page[number]", "page[size]")
    val filter = when (getParameter("filter[read]")) {
        null -> false
        "false" -> true
        else -> badParameter("filter[read]")
    }
    val number = getParameter("page[number]")
    val size = getParameter("page[size]")
    if (number == null && size == null) return filter to null
    val parsedNumber = number?.toIntOrNull()?.takeIf { it >= 1 } ?: badParameter("page[number]")
    val parsedSize = size?.toIntOrNull()?.takeIf { it in 1..100 } ?: badParameter("page[size]")
    return filter to PageRequest(parsedNumber, parsedSize)
}

internal fun HttpServletRequest.booleanAttribute(type: String, id: String, field: String): Boolean {
    val attributes = attributes(type, id, setOf(field))
    val source = ErrorSource(pointer = "/data/attributes/$field")
    val value = attributes[field] ?: reject(ErrorCode.REQUIRED_FIELD, source)
    return (value as? JsonPrimitive)?.takeUnless { it.isString }?.booleanOrNull ?: reject(ErrorCode.INVALID_TYPE, source)
}

internal fun HttpServletRequest.attributes(type: String, id: String?, fields: Set<String>): JsonObject {
    accepts()
    query()
    requireBodyType(jsonApiMedia)
    val bytes = inputStream.readNBytes(65_537)
    if (bytes.size > 65_536) reject(ErrorCode.REQUEST_TOO_LARGE)
    val raw = try {
        JsonApiJson.parseToJsonElement(bytes.decodeToString(throwOnInvalidSequence = true))
    } catch (_: SerializationException) {
        reject(ErrorCode.MALFORMED_JSON)
    } catch (_: java.nio.charset.CharacterCodingException) {
        reject(ErrorCode.MALFORMED_JSON)
    }
    if (raw !is JsonObject || "errors" in raw) invalid("")
    val document = try {
        JsonApiJson.decodeFromJsonElement<JsonApiDocument>(raw)
    } catch (_: IllegalArgumentException) {
        invalid("")
    }
    if (document.included?.isNotEmpty() == true) invalid("/included")
    val data = document.data as? JsonObject ?: invalid("/data")
    if (data["type"]?.stringValue() != type)
        reject(ErrorCode.RESOURCE_TYPE_CONFLICT, ErrorSource(pointer = "/data/type"))
    if ("id" in data && (id == null || data["id"]?.stringValue() != id))
        reject(ErrorCode.INVALID_VALUE, ErrorSource(pointer = "/data/id"))
    if ("relationships" in data) reject(ErrorCode.UNSUPPORTED_FIELD, ErrorSource(pointer = "/data/relationships"))
    val attributes = data["attributes"] as? JsonObject ?: invalid("/data/attributes")
    if (attributes.keys.any { it !in fields })
        reject(ErrorCode.UNSUPPORTED_FIELD, ErrorSource(pointer = "/data/attributes"))
    return attributes
}

internal fun JsonElement.stringValue() = (this as? JsonPrimitive)?.takeIf { it.isString }?.content
private fun invalid(pointer: String): Nothing = reject(ErrorCode.INVALID_DOCUMENT, ErrorSource(pointer = pointer))
