CREATE TABLE IF NOT EXISTS engagement_events (
    engagement_id CHAR(22) NOT NULL PRIMARY KEY,
    events ARRAY NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    CONSTRAINT fkey FOREIGN KEY (engagement_id)
    REFERENCES engagement_reports (engagement_id)
);
