-- Removes target rows that a restatement of a reloaded date dropped.
-- Date and version guards run before the anti-join. See frontrow.md.

-- The HAVING skips a date whose batch holds a NULL key. Such a batch matches
-- no target key, so without it the delete would empty the date.

-- Only reaches a date the landing batch carries. A date the vendor sends
-- again is cleaned here; one it has stopped sending is not. See frontrow.md.

-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING
-- sqlfluff:templater:python:context:date_column_name: report_date
-- sqlfluff:templater:python:context:join_condition: equal_null(tgt.k, src.k)
-- sqlfluff:templater:python:context:null_key_predicate: src_k IS NULL

DELETE FROM {table_name} AS tgt
USING (
    SELECT
        {date_column_name} AS reloaded_date,
        max(_source_modified_at) AS version
    FROM {landing_table_name}
    GROUP BY 1
    HAVING count_if({null_key_predicate}) = 0
) AS reloaded
WHERE
    tgt.{date_column_name} = reloaded.reloaded_date
    AND tgt._source_modified_at < reloaded.version
    AND NOT EXISTS (
        SELECT 1
        FROM {landing_table_name} AS src
        WHERE {join_condition}
    );
