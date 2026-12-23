CREATE TABLE IF NOT EXISTS flows (
    flow_id VARCHAR NOT NULL,
    flow_name VARCHAR,
    flow_description VARCHAR,
    channel VARCHAR,
    channel_source VARCHAR,
    status VARCHAR,
    modified_by VARCHAR,
    last_modified_time TIMESTAMP_TZ,
    entry_points ARRAY,
    flow_versions ARRAY,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (flow_id, _loaded_at)
);
