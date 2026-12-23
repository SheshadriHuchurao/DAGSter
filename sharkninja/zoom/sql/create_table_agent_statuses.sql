CREATE TABLE IF NOT EXISTS agent_statuses (
    user_id CHAR(22),
    display_name VARCHAR NOT NULL,
    status_id VARCHAR NOT NULL,
    occupied_queue_id VARCHAR,
    occupied_queue_name VARCHAR,
    occupied_engagement_id CHAR(22),
    status_name VARCHAR NOT NULL,
    sub_status_id VARCHAR,
    sub_status_name VARCHAR,
    start_time TIMESTAMP_TZ NOT NULL,
    end_time TIMESTAMP_TZ NOT NULL,
    duration INT NOT NULL,
    CONSTRAINT pkey PRIMARY KEY (display_name, start_time, end_time),
    CONSTRAINT fkey FOREIGN KEY (occupied_engagement_id)
    REFERENCES engagement_reports (engagement_id)
);
