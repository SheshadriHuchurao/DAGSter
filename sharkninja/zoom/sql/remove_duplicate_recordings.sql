USE SCHEMA zoom;

CREATE OR REPLACE TABLE duplicate_recordings AS
SELECT *
FROM recordings
WHERE recording_id IN (
    SELECT inside.recording_id
    FROM recordings AS inside
    WHERE inside.recording_start_time > DATEADD(DAY, -2, TO_DATE('{date_}'))
    GROUP BY inside.recording_id
    HAVING COUNT(*) > 1
);

DELETE
FROM recordings
WHERE recording_id IN (
    SELECT recording_id
    FROM duplicate_recordings
);

INSERT INTO recordings
SELECT DISTINCT
    recording_id,
    cc_queue_id,
    queue_name,
    recording_duration,
    download_url,
    transcript_url,
    playback_url,
    recording_start_time,
    recording_end_time,
    user_id,
    display_name,
    user_email,
    recording_type,
    channel,
    direction,
    owner_id,
    owner_name,
    owner_type,
    engagement_id,
    flow_name,
    flow_id
FROM duplicate_recordings;
