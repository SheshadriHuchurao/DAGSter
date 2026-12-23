-- Upserts the landing table onto the target's business key.
--
-- The QUALIFY guards duplicate keys the vendor has emitted before -- 450 rows
-- across the NA sales export -- which MERGE rejects outright. hash(raw_data)
-- ends the ordering so the survivor is stable when rows share a file, and so
-- one modified time.
--
-- equal_null in the join, so a NULL key matches an existing NULL rather than
-- inserting a duplicate on every reload.
--
-- The WHEN MATCHED guard stops a stale batch from overwriting a newer one
-- already merged.
--
-- MERGE never deletes: a row absent from a restatement stays in the target.

-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING
-- sqlfluff:templater:python:context:key_column_names: dummy_key
-- sqlfluff:templater:python:context:source_key_column_names: src.dummy_key
-- sqlfluff:templater:python:context:join_condition: equal_null(tgt.k, src.k)
-- sqlfluff:templater:python:context:order_by: _source_modified_at DESC

MERGE INTO {table_name} AS tgt
USING (
    SELECT
        {key_column_names},
        raw_data,
        source_filename,
        _source_modified_at,
        _loaded_at
    FROM {landing_table_name}
    QUALIFY row_number() OVER (
        PARTITION BY {key_column_names}
        ORDER BY {order_by}
    ) = 1
) AS src
    ON {join_condition}
WHEN MATCHED AND src._source_modified_at > tgt._source_modified_at THEN
    UPDATE SET
        tgt.raw_data = src.raw_data,
        tgt.source_filename = src.source_filename,
        tgt._source_modified_at = src._source_modified_at,
        tgt._loaded_at = src._loaded_at
WHEN NOT MATCHED THEN
    INSERT (
        {key_column_names},
        raw_data,
        source_filename,
        _source_modified_at,
        _loaded_at
    )
    VALUES (
        {source_key_column_names},
        src.raw_data,
        src.source_filename,
        src._source_modified_at,
        src._loaded_at
    );
