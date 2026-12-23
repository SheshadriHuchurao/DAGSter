CREATE TABLE IF NOT EXISTS variable_logs (
    variable_log_id CHAR(36) PRIMARY KEY NOT NULL,
    engagement_id CHAR(22) NOT NULL,
    flow_id CHAR(22) NOT NULL,
    flow_name VARCHAR NOT NULL,
    widget_name VARCHAR,
    variable_name VARCHAR NOT NULL,
    variable_value VARCHAR,
    group_type CHAR(6) NOT NULL,
    data_type VARCHAR(8) NOT NULL,
    created_at TIMESTAMP_TZ NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
