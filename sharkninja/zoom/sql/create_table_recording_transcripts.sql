CREATE TABLE IF NOT EXISTS recording_transcripts (
    recording_id CHAR(22) NOT NULL PRIMARY KEY,
    transcript TEXT,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    CONSTRAINT fkey FOREIGN KEY (recording_id)
    REFERENCES recordings (recording_id)
);
