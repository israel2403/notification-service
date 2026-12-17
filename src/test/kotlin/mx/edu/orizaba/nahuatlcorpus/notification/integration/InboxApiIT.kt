package mx.edu.orizaba.nahuatlcorpus.notification.integration

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock.get
import com.github.tomakehurst.wiremock.client.WireMock.okJson
import com.github.tomakehurst.wiremock.core.WireMockConfiguration
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.crypto.ECDSASigner
import com.nimbusds.jose.jwk.Curve
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.gen.ECKeyGenerator
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.SignedJWT
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.Date
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.*
import kotlinx.serialization.json.*
import mx.edu.orizaba.nahuatlcorpus.notification.application.NotificationEvents
import mx.edu.orizaba.nahuatlcorpus.notification.domain.Rule
import mx.edu.orizaba.nahuatlcorpus.notification.envelope
import mx.edu.orizaba.nahuatlcorpus.notification.request
import mx.edu.orizaba.nahuatlcorpus.shared.jsonapi.JSON_API_MEDIA_TYPE
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.context.annotation.Primary
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.postgresql.PostgreSQLContainer

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = ["notification.kafka.enabled=false"])
@Import(InboxApiIT.TestClock::class)
class InboxApiIT {
    @LocalServerPort private var port = 0
    @Autowired private lateinit var events: NotificationEvents

    @Test
    fun listsOnlyCallerVisibleItemsAndMarksThemReadIdempotently() {
        val day = Instant.parse("2026-12-14T23:00:00Z")
        now.set(day)
        val owner = UUID.randomUUID()
        val other = UUID.randomUUID()
        val ownerToken = token(owner)
        val otherToken = token(other)
        val path = "/api/v1/notifications"
        ingest(owner, Rule.C1, day.minusSeconds(60), "older")
        ingest(owner, Rule.C2, day, "newer")
        ingest(other, Rule.C3, day, "other")

        assertEquals("AUTHENTICATION_REQUIRED", send("GET", path).document(401).errorCode())
        assertEquals("INVALID_VALUE",
            send("GET", "$path?page%5Bsize%5D=1", ownerToken).document(422).errorCode())
        val paged = send("GET", "$path?page%5Bnumber%5D=1&page%5Bsize%5D=1", ownerToken).document(200)
        assertEquals(2, paged.unread())
        val page = paged.getValue("meta").jsonObject.getValue("page").jsonObject
        assertEquals(2, page.getValue("total").jsonPrimitive.int)
        assertEquals(2, page.getValue("totalPages").jsonPrimitive.int)
        val newest = paged.getValue("data").jsonArray.single().jsonObject
        assertEquals("C2", newest.getValue("attributes").jsonObject.getValue("rule").jsonPrimitive.content)
        val id = newest.getValue("id").jsonPrimitive.content
        val patch = """{"data":{"type":"notifications","id":"$id","attributes":{"read":true}}}"""
        assertEquals("RESOURCE_NOT_FOUND", send("PATCH", "$path/$id", otherToken, patch).document(404).errorCode())
        val read = send("PATCH", "$path/$id", ownerToken, patch).document(200).attributes()
        assertTrue(read.getValue("read").jsonPrimitive.boolean)
        now.set(day.plusSeconds(10))
        assertEquals(read, send("PATCH", "$path/$id", ownerToken, patch).document(200).attributes())

        val unread = send("GET", "$path?filter%5Bread%5D=false", ownerToken).document(200)
        assertEquals(1, unread.unread())
        assertEquals(1, unread.getValue("data").jsonArray.size)

        val night = Instant.parse("2026-12-15T03:00:00Z")
        now.set(night)
        ingest(owner, Rule.C3, night, "held")
        val readAll = send("POST", "$path/read-all", ownerToken).document(200)
        assertEquals(1, readAll.getValue("meta").jsonObject.getValue("updated").jsonPrimitive.int)
        assertEquals(0, send("GET", path, ownerToken).document(200).unread())
        assertEquals(1, send("GET", path, otherToken).document(200).unread())
        now.set(Instant.parse("2026-12-15T14:00:00Z"))
        assertEquals(1, send("GET", path, ownerToken).document(200).unread())
    }

    @Test
    fun preferencesDefaultToEnabledAndOptOutDoesNotSuppressCorrections() {
        val night = Instant.parse("2026-12-15T03:00:00Z")
        now.set(night)
        val user = UUID.randomUUID()
        val jwt = token(user)
        val path = "/api/v1/notification-preferences/me"
        assertTrue(send("GET", path, jwt).document(200).attributes().getValue("remindersEnabled").jsonPrimitive.boolean)
        val off = """{"data":{"type":"notification-preferences","attributes":{"remindersEnabled":false}}}"""
        assertFalse(send("PATCH", path, jwt, off).document(200).attributes().getValue("remindersEnabled").jsonPrimitive.boolean)
        assertFalse(send("GET", path, jwt).document(200).attributes().getValue("remindersEnabled").jsonPrimitive.boolean)
        ingest(user, Rule.C1, night, "dropped")
        ingest(user, Rule.C5, night, "correction")
        val document = send("GET", "/api/v1/notifications", jwt).document(200)
        assertEquals(1, document.unread())
        assertEquals("C5", document.getValue("data").jsonArray.single().jsonObject
            .getValue("attributes").jsonObject.getValue("rule").jsonPrimitive.content)
    }

    private fun ingest(user: UUID, rule: Rule, at: Instant, key: String) =
        events.accept(user.toString(), envelope(request(user, rule, "$user:$key"), at))

    private fun send(method: String, path: String, token: String? = null, body: String? = null): HttpResponse<String> {
        val request = HttpRequest.newBuilder(URI.create("http://localhost:$port$path"))
            .header("Accept", JSON_API_MEDIA_TYPE).header("X-Request-Id", "abc12345-inbox")
        token?.let { request.header("Authorization", "Bearer $it") }
        body?.let { request.header("Content-Type", JSON_API_MEDIA_TYPE) }
        return HttpClient.newHttpClient().use {
            it.send(request.method(method, body?.let(HttpRequest.BodyPublishers::ofString)
                ?: HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString())
        }
    }

    private fun HttpResponse<String>.document(status: Int): JsonObject {
        assertEquals(status, statusCode())
        assertEquals(JSON_API_MEDIA_TYPE, headers().firstValue("Content-Type").orElse("").substringBefore(';'))
        assertEquals("abc12345-inbox", headers().firstValue("X-Request-Id").orElseThrow())
        return Json.parseToJsonElement(body()).jsonObject
    }

    private fun JsonObject.errorCode() = getValue("errors").jsonArray.single().jsonObject.getValue("code").jsonPrimitive.content
    private fun JsonObject.unread() = getValue("meta").jsonObject.getValue("unread").jsonPrimitive.int
    private fun JsonObject.attributes() = getValue("data").jsonObject.getValue("attributes").jsonObject

    @TestConfiguration(proxyBeanMethods = false)
    class TestClock {
        @Bean @Primary
        fun fixedClock(): Clock = object : Clock() {
            override fun getZone(): ZoneId = ZoneOffset.UTC
            override fun withZone(zone: ZoneId): Clock = Clock.fixed(now.get(), zone)
            override fun instant(): Instant = now.get()
        }
    }

    companion object {
        @Container @JvmField val postgres = PostgreSQLContainer("postgres:17-alpine")
        private val now = AtomicReference(Instant.parse("2026-12-14T23:00:00Z"))
        private val signing = ECKeyGenerator(Curve.P_384).keyID("fixture").generate()
        private val jwks = WireMockServer(WireMockConfiguration.options().dynamicPort())

        @JvmStatic @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            jwks.start()
            jwks.stubFor(get("/jwks").willReturn(okJson(JWKSet(signing.toPublicJWK()).toString())))
            registry.add("spring.datasource.url") { postgres.jdbcUrl }
            registry.add("spring.datasource.username") { postgres.username }
            registry.add("spring.datasource.password") { postgres.password }
            registry.add("spring.security.oauth2.resourceserver.jwt.jwk-set-uri") { "${jwks.baseUrl()}/jwks" }
        }

        @JvmStatic @AfterAll fun close() = jwks.stop()

        private fun token(user: UUID): String {
            val claims = JWTClaimsSet.Builder().subject(user.toString()).issuer("nahuatl-corpus").audience("nahuatl-corpus")
                .expirationTime(Date.from(Instant.now().plusSeconds(300))).claim("roles", listOf("CONTRIBUTOR")).build()
            return SignedJWT(JWSHeader.Builder(JWSAlgorithm.ES384).keyID(signing.keyID).build(), claims)
                .apply { sign(ECDSASigner(signing)) }.serialize()
        }
    }
}
