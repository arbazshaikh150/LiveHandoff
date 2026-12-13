CREATE TABLE IF NOT EXISTS sessions (
    session_id BIGINT PRIMARY KEY,

    -- For now i am making all the process to be of same RAM requirement ( 64MB = 64 * 1024 * 1024 )
    required_ram_bytes BIGINT NOT NULL
        DEFAULT 67108864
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
