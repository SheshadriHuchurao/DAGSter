CREATE TABLE IF NOT EXISTS dispositions (
    disposition_id VARCHAR NOT NULL,
    disposition_name VARCHAR,
    disposition_description VARCHAR,
    disposition_type VARCHAR,
    status VARCHAR,
    queue_count INT,
    modified_by VARCHAR,
    last_modified_time TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (disposition_id, _loaded_at)
);
