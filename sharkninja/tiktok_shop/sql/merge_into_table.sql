ALTER TABLE {table_name}
ADD COLUMN IF NOT EXISTS _loaded_at TIMESTAMP_TZ;

-- Backfills rows that predate the column, which the ALTER at the foot of this
-- script then forbids. On a table that has run this once it matches nothing.
UPDATE {table_name}
SET _loaded_at = CURRENT_TIMESTAMP()
WHERE _loaded_at IS NULL;

-- OR REPLACE because a temporary table outlives the statement that failed
-- after creating it, so a retry on the same connection would otherwise fail
-- on the name rather than on the original problem.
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

-- The QUALIFY stages at most one row per key, so the target never gains a
-- duplicate; the paired ``count_duplicates`` check re-reads that invariant
-- after the load, which is why no full-table repair pass follows.
--
-- The key is cast to STRING on both sides, as the dated script does. Two
-- VARIANTs holding the same id under different types do not compare equal, so
-- an uncast key would merge them as distinct rows while the check -- which
-- counts DISTINCT ...::STRING -- reported a duplicate no later run clears.
MERGE INTO {table_name} AS target
USING (
    SELECT {column_name}, _loaded_at
    FROM {table_name}_staging
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY {column_name}:{unique_key}::STRING
        ORDER BY
            {column_name}:update_time::NUMBER DESC NULLS LAST,
            _loaded_at DESC
    ) = 1
) AS source
    ON
        target.{column_name}:{unique_key}::STRING
        = source.{column_name}:{unique_key}::STRING
-- Never move a row backwards in time. The QUALIFY above keeps one run's
-- staged rows in order, but two runs of the same dataset for one shop are not
-- serialized, so a slower run holding an older read can land after a faster
-- one -- and these datasets deliberately re-read an overlap window, so both
-- runs carry the same keys. Comparing the timestamps makes the merge
-- order-independent rather than last-writer-wins.
--
-- A key with no ``update_time`` on either side updates unconditionally, which
-- is what the per-item detail datasets need: they merge through this same
-- script and carry no ``update_time`` at all, so a bare comparison would be
-- NULL for every row and silently stop updating them.
WHEN MATCHED AND (
    source.{column_name}:update_time::NUMBER IS NULL
    OR target.{column_name}:update_time::NUMBER IS NULL
    OR source.{column_name}:update_time::NUMBER
    >= target.{column_name}:update_time::NUMBER
) THEN
    UPDATE SET
        {column_name} = source.{column_name},
        _loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT ({column_name}, _loaded_at)
    VALUES (source.{column_name}, CURRENT_TIMESTAMP());

-- Enforce the codebase standard on legacy tables that predate the column; the
-- UPDATE above and the merge together leave no NULL behind. Snowflake cannot
-- retrofit a column default via ALTER, so only NOT NULL is enforced here and
-- every writer supplies ``_loaded_at`` explicitly.
ALTER TABLE {table_name} ALTER COLUMN _loaded_at SET NOT NULL;
