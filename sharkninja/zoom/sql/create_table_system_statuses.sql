CREATE TABLE IF NOT EXISTS system_statuses (
    status_id VARCHAR NOT NULL,
    status_name VARCHAR,
    status_type VARCHAR,
    status_category VARCHAR,
    enable BOOLEAN,
    status_assigned_queues ARRAY,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (status_id, _loaded_at)
);
