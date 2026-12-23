CREATE TABLE IF NOT EXISTS queues (
    queue_id VARCHAR,
    cc_queue_id VARCHAR NOT NULL,
    queue_name VARCHAR,
    agents_count INT,
    supervisors_count INT,
    channel_types ARRAY,
    channel VARCHAR,
    modified_by VARCHAR,
    last_modified_time TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (cc_queue_id, _loaded_at)
);
