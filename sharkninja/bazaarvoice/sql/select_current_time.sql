-- The cut-off for the removal check comes from the same clock as _loaded_at.
SELECT CURRENT_TIMESTAMP()::TIMESTAMP_TZ AS now_utc;
