CREATE TABLE IF NOT EXISTS survey_statuses (
    engagement_id CHAR(22) NOT NULL PRIMARY KEY,
    triggered BOOLEAN NOT NULL,
    answered BOOLEAN NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    CONSTRAINT fkey FOREIGN KEY (engagement_id)
    REFERENCES engagement_reports (engagement_id)
);
