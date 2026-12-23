ALTER TABLE {table_name}
ADD COLUMN IF NOT EXISTS _loaded_at TIMESTAMP_TZ;

UPDATE {table_name}
SET _loaded_at = CURRENT_TIMESTAMP()
WHERE _loaded_at IS NULL;

CREATE OR REPLACE TEMPORARY TABLE {table_name}_staging
LIKE {table_name};

COPY INTO {table_name}_staging ({column_name}, _loaded_at)
FROM (
    SELECT
        $1 AS {column_name},
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}
)
CREDENTIALS = (AWS_KEY_ID = '{key_id}' AWS_SECRET_KEY = '{secret_key}')
FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE)
ON_ERROR = 'ABORT_STATEMENT';

MERGE INTO {table_name} AS target
USING (
    SELECT
        {column_name},
        _loaded_at
    FROM {table_name}_staging
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY
            {column_name}:{unique_key}::STRING,
            {column_name}:{date_key}::DATE
        ORDER BY _loaded_at DESC
    ) = 1
) AS source
    ON
        target.{column_name}:{unique_key}::STRING
        = source.{column_name}:{unique_key}::STRING
        AND target.{column_name}:{date_key}::DATE
        = source.{column_name}:{date_key}::DATE
WHEN MATCHED THEN
    UPDATE SET
        {column_name} = source.{column_name},
        _loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT ({column_name}, _loaded_at)
    VALUES (source.{column_name}, CURRENT_TIMESTAMP());

-- Enforce the codebase standard on legacy tables that predate the column.
-- The UPDATE above populates ``_loaded_at`` on every pre-existing row and the
-- merge sets it on every row it touches, so the constraint always holds.
-- (Snowflake cannot retrofit a non-sequence column default via ALTER, so only
-- NOT NULL is enforced here; every writer supplies ``_loaded_at`` explicitly.)
ALTER TABLE {table_name} ALTER COLUMN _loaded_at SET NOT NULL;
