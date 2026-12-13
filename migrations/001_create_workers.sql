CREATE TABLE IF NOT EXISTS workers (
    worker_id VARCHAR(100) PRIMARY KEY,

    host VARCHAR(255) NOT NULL,

    control_port INTEGER NOT NULL
        CHECK (control_port BETWEEN 1 AND 65535),

    total_ram_bytes BIGINT NOT NULL
        CHECK (total_ram_bytes > 0),

    reserved_ram_bytes BIGINT NOT NULL DEFAULT 0,

    cpu_cores INTEGER NOT NULL
        CHECK (cpu_cores > 0),

    status VARCHAR(20) NOT NULL DEFAULT 'OFFLINE'
        CHECK (
            status IN (
                'ONLINE',
                'OFFLINE',
                'DRAINING'
            )
        ),

    last_heartbeat TIMESTAMPTZ,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CHECK (
        reserved_ram_bytes >= 0
        AND reserved_ram_bytes <= total_ram_bytes
    )
);
