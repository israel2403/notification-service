# Notification service

The in-app inbox consumes `NotificationRequested` from
`notifications.requested` as group `notifier`. The consumer commits the Kafka
offset after the inbox mutation and processed event receipt commit together.
It acknowledges duplicates by both event ID and the producer's `dedupKey`.
Receipts are retained when inbox rows expire, so replay does not recreate them.

Quiet hours use the receipt time and the event's optional `timeZone`, with
America/Mexico_City as the default. Requests received from 21:00 until 08:00
become visible at the next local 08:00. Preferences default to enabled. An
opt-out drops subsequent non-C5 requests and retains only audit metadata for
them. Existing inbox items keep their visibility schedule. Correction
requests (C5) bypass quiet hours and opt-out.

## HTTP API

Send an identity-service bearer token and `Accept: application/vnd.api+json`.
All reads and mutations are scoped to the token subject.

| Request | Behavior |
| --- | --- |
| `GET /api/v1/notifications` | Newest visible items first. Use `filter[read]=false` for unread items only. `meta.unread` counts all visible unread items. |
| `PATCH /api/v1/notifications/{id}` | Set `read` to `true`. Repeat requests preserve the original `readAt`. An unavailable or foreign ID returns 404. |
| `POST /api/v1/notifications/read-all` | A bodyless request that marks visible items read and returns `meta.updated`. |
| `GET /api/v1/notification-preferences/me` | Read `remindersEnabled`. |
| `PATCH /api/v1/notification-preferences/me` | Set `remindersEnabled` to a JSON boolean. |

Supply both `page[number]` (starting at 1) and `page[size]` (1–100) to paginate.
Paged results put `number`, `size`, `total` and `totalPages` in `meta.page`.
Omit both to list up to 500 items. Resource attributes include `rule`,
`title`, `body`, `deepLink`, `createdAt`, `read`, and `readAt`.

Use JSON:API `Content-Type` for the PATCH requests. The URL identifies the
resource. If supplied, `data.id` must match its ID.

```json
{"data":{"type":"notifications","attributes":{"read":true}}}
```

```json
{"data":{"type":"notification-preferences","attributes":{"remindersEnabled":false}}}
```

## Configuration

Set `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, and
`SPRING_DATASOURCE_PASSWORD`. Flyway creates the `notification_service` schema.
Kafka uses `NOTIFICATION_KAFKA_BOOTSTRAP`, `NOTIFICATION_KAFKA_USERNAME`,
`NOTIFICATION_KAFKA_PASSWORD` and `NOTIFICATION_KAFKA_CA_PATH` for SASL_SSL
SCRAM-SHA-512 with PEM trust. Set `NOTIFICATION_KAFKA_ENABLED=false` for a
consumer-free startup and `IDENTITY_JWKS_URI` to override the in-cluster JWKS URL.

Retention runs daily at 03:00 Mexico City time. Read notifications expire
90 days after creation and unread or dropped notifications after 180 days.
Override with `NOTIFICATION_RETENTION_READ_DAYS`,
`NOTIFICATION_RETENTION_UNREAD_DAYS`, or `NOTIFICATION_RETENTION_CRON`.

Logs use ECS JSON with the validated or generated `request.id`. Set
`LOG_ENVIRONMENT` for the deployment environment and `LOG_FORMAT=` for plain
text locally.

Run `./gradlew test` with Docker for the PostgreSQL and Kafka integration tests.
`./gradlew bootJar` creates `build/libs/notification-service.jar`.

Phase 5b will add device registration and FCM delivery. Transient push
failures will go to `notifications.retry` for delayed delivery. After five
failed attempts, `notifications.dlt` will hold the failed deliveries for
inspection. Phase 5b will require the corresponding Kafka ACLs.
