CREATE TABLE sessions (
    session_id BIGINT PRIMARY KEY,

    required_ram_bytes BIGINT NOT NULL
        CHECK (required_ram_bytes > 0),

    device_metadata JSONB NOT NULL DEFAULT '{}',

    status VARCHAR(20) NOT NULL DEFAULT 'CREATING'
        CHECK (
            status IN (
                'CREATING',
                'ACTIVE',
                'FAILED',
                'MIGRATING',
                'TERMINATED'
            )
        ),

    error_message TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
