CREATE TABLE IF NOT EXISTS kafka_partitions (
    topic_name VARCHAR(255) NOT NULL,

    partition_id INTEGER NOT NULL
        CHECK (partition_id >= 0),

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (topic_name, partition_id)
);
