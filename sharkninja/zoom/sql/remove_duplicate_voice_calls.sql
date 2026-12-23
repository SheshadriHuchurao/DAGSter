USE SCHEMA zoom;

CREATE OR REPLACE TABLE duplicate_voice_calls AS
SELECT *
FROM voice_calls
WHERE engagement_id IN (
    SELECT inside.engagement_id
    FROM voice_calls AS inside
    WHERE inside.start_time > DATEADD(DAY, -2, TO_DATE('{date_}'))
    GROUP BY inside.engagement_id
    HAVING COUNT(*) > 1
);

DELETE
FROM voice_calls
WHERE engagement_id IN (
    SELECT engagement_id
    FROM duplicate_voice_calls
);

INSERT INTO voice_calls
SELECT DISTINCT
    engagement_id,
    direction,
    call_legs,
    distributions,
    types,
    caller_number_type,
    callee_number_type,
    start_time,
    end_time,
    total_duration,
    queues,
    agents,
    flows,
    country_name,
    recorded,
    monitored,
    inbox,
    result,
    calling_party,
    charge,
    rates
FROM duplicate_voice_calls;
