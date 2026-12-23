ALTER TABLE {table_name}
ADD COLUMN IF NOT EXISTS _loaded_at TIMESTAMP_TZ;

UPDATE {table_name}
SET _loaded_at = CURRENT_TIMESTAMP()
WHERE _loaded_at IS NULL;

COPY INTO {table_name} ({column_name}, _loaded_at)
FROM (
    SELECT
        $1 AS {column_name},
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}
)
CREDENTIALS = (AWS_KEY_ID = '{key_id}' AWS_SECRET_KEY = '{secret_key}')
FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE)
ON_ERROR = 'ABORT_STATEMENT';
