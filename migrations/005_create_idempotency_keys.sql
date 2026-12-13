CREATE TABLE IF NOT EXISTS idempotency_keys (
    session_id BIGINT NOT NULL
        REFERENCES sessions(session_id),

    event_id VARCHAR(128) NOT NULL,

    payload_hash BYTEA NOT NULL,

    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (session_id, event_id)
);
