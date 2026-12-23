CREATE TABLE IF NOT EXISTS surveys (
    survey_id CHAR(22) NOT NULL,
    survey_name VARCHAR NOT NULL,
    engagement_id CHAR(22) NOT NULL PRIMARY KEY,
    queue_id CHAR(22),
    queue_name VARCHAR,
    flow_id CHAR(22),
    flow_name VARCHAR,
    survey_trigger_level INT NOT NULL,
    survey_results ARRAY NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    CONSTRAINT fkey FOREIGN KEY (engagement_id)
    REFERENCES engagement_reports (engagement_id)
);
