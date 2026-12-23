-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:batch_table_name: DUMMY_BATCH
-- sqlfluff:templater:python:context:batch_match_condition: batch.x = target.y
-- sqlfluff:templater:python:context:campaign_scope: AND TRUE

-- Rows missing from this run's full pull are flagged, not removed.
-- campaign_scope skips campaigns whose records came back incomplete.
UPDATE {table_name} AS target
SET
    _is_deleted = TRUE,
    _loaded_at = CURRENT_TIMESTAMP()
WHERE
    NOT target._is_deleted
    AND NOT EXISTS (
        SELECT 1
        FROM {batch_table_name} AS batch
        WHERE {batch_match_condition}
    )
    {campaign_scope};
