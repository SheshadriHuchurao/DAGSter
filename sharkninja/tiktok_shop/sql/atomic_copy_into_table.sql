CREATE TABLE IF NOT EXISTS {staging_table} (
    {column_name} VARIANT,
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP() NOT NULL
);

TRUNCATE TABLE {staging_table};

COPY INTO {staging_table} ({column_name}, _loaded_at)
FROM (
    SELECT
        $1 AS {column_name},
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}
)
CREDENTIALS = (AWS_KEY_ID = '{key_id}' AWS_SECRET_KEY = '{secret_key}')
FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE)
FORCE = TRUE
ON_ERROR = 'ABORT_STATEMENT';

ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS _loaded_at TIMESTAMP_TZ;

INSERT OVERWRITE INTO {table_name} ({column_name}, _loaded_at)
SELECT
    {column_name},
    _loaded_at
FROM {staging_table};

-- Enforce the codebase standard on legacy tables that predate the column.
-- The overwrite above populates ``_loaded_at`` on every row, so the
-- constraint always holds. (Snowflake cannot retrofit a non-sequence column
-- default via ALTER, so only NOT NULL is enforced here; every writer
-- supplies ``_loaded_at`` explicitly.)
ALTER TABLE {table_name} ALTER COLUMN _loaded_at SET NOT NULL;
