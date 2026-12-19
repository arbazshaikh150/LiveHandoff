CREATE TABLE IF NOT EXISTS assignments (
    session_id BIGINT PRIMARY KEY
        REFERENCES sessions(session_id),

    worker_id VARCHAR(100) NOT NULL
        REFERENCES workers(worker_id),

    topic_name VARCHAR(255) NOT NULL,

    partition_id INTEGER NOT NULL,

    ownership_epoch BIGINT NOT NULL DEFAULT 1
        CHECK (ownership_epoch > 0),

    start_offset BIGINT
        CHECK (start_offset >= 0),

    assigned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    FOREIGN KEY (topic_name, partition_id)
        REFERENCES kafka_partitions(
            topic_name,
            partition_id
        ),

    UNIQUE (topic_name, partition_id)
);

CREATE INDEX IF NOT EXISTS idx_assignments_worker
ON assignments(worker_id);
