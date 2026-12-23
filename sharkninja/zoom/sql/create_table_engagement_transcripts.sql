CREATE TABLE IF NOT EXISTS engagement_transcripts (
    engagement_id CHAR(22) NOT NULL PRIMARY KEY,
    transcript_url VARCHAR NOT NULL,
    transcript_content TEXT,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
