CREATE TABLE devices (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    token text NOT NULL UNIQUE CHECK (char_length(token) BETWEEN 1 AND 4096),
    platform text NOT NULL CHECK (platform = 'android'),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);
CREATE INDEX devices_user_idx ON devices(user_id);

CREATE TABLE push_outbox (
    id uuid PRIMARY KEY,
    notification_id uuid NOT NULL REFERENCES inbox(id) ON DELETE CASCADE,
    user_id uuid NOT NULL,
    device_id uuid NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    deliver_after timestamptz NOT NULL,
    sent_at timestamptz,
    attempts int NOT NULL DEFAULT 0
);
CREATE INDEX push_outbox_pending_idx ON push_outbox(deliver_after, id)
    WHERE sent_at IS NULL AND attempts < 5;
