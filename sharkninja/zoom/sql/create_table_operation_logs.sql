CREATE TABLE IF NOT EXISTS operation_logs (
    time TIMESTAMP_TZ NOT NULL,
    operator VARCHAR,
    category VARCHAR,
    object_name VARCHAR,
    operation_log_id CHAR(22) NOT NULL PRIMARY KEY,
    action VARCHAR NOT NULL,
    operation_detail VARCHAR NOT NULL,
    agent_region_id VARCHAR,
    agent_region_name VARCHAR,
    team_id VARCHAR,
    team_name VARCHAR,
    object_id VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
