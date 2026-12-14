CREATE TABLE inbox (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    rule text NOT NULL CHECK (rule IN ('C1', 'C2', 'C3', 'C4', 'C5', 'S1', 'S2', 'S3')),
    dedup_key text NOT NULL UNIQUE,
    title text,
    body text,
    deep_link text,
    created_at timestamptz NOT NULL,
    deliver_after timestamptz NOT NULL,
    read_at timestamptz,
    drop_reason text CHECK (drop_reason = 'OPT_OUT'),
    CHECK (
        (drop_reason IS NULL AND title IS NOT NULL AND body IS NOT NULL AND deep_link IS NOT NULL)
        OR (drop_reason IS NOT NULL AND title IS NULL AND body IS NULL AND deep_link IS NULL AND read_at IS NULL)
    )
);

CREATE INDEX inbox_by_user ON inbox (user_id, created_at DESC, id DESC) WHERE drop_reason IS NULL;
CREATE INDEX inbox_unread_by_user ON inbox (user_id, deliver_after) WHERE drop_reason IS NULL AND read_at IS NULL;
CREATE INDEX inbox_retention ON inbox (created_at);

CREATE TABLE preferences (
    user_id uuid PRIMARY KEY,
    reminders_enabled boolean NOT NULL DEFAULT true,
    updated_at timestamptz NOT NULL
);

CREATE TABLE processed_events (
    event_id uuid PRIMARY KEY,
    dedup_key text UNIQUE
);
