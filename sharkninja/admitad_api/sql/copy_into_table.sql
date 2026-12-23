COPY INTO {table_name} ({column_name})
FROM @{stage_name}
CREDENTIALS = (AWS_KEY_ID = '{key_id}' AWS_SECRET_KEY = '{secret_key}')
FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE)
ON_ERROR = 'CONTINUE';

-- Backstop for tables created before _loaded_at had a NOT NULL default.
-- Snowflake cannot add a CURRENT_TIMESTAMP() default to an existing
-- column, so legacy rows are stamped here. No-op for new tables.
ALTER TABLE {table_name}
ADD COLUMN IF NOT EXISTS _loaded_at TIMESTAMP_TZ;

UPDATE {table_name}
SET _loaded_at = CURRENT_TIMESTAMP()
WHERE _loaded_at IS NULL;

DELETE FROM {table_name} AS dst
USING (
    SELECT
        {column_name}:id AS action_id,
        MAX(_loaded_at) AS latest_loaded_at
    FROM {table_name}
    GROUP BY {column_name}:id
) AS latest
WHERE
    dst.{column_name}:id = latest.action_id
    AND dst._loaded_at < latest.latest_loaded_at;
