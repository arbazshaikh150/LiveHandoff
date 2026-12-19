CREATE TABLE IF NOT EXISTS outbox (
    outbox_id BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,

    session_id BIGINT NOT NULL,

    event_id VARCHAR(128) NOT NULL,

    payload JSONB NOT NULL,

    retry_count INTEGER NOT NULL DEFAULT 0,

    last_error TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    published_at TIMESTAMPTZ,

    UNIQUE (session_id, event_id),

    FOREIGN KEY (session_id, event_id)
        REFERENCES idempotency_keys(
            session_id,
            event_id
        )
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
ON outbox(outbox_id)
WHERE published_at IS NULL;
