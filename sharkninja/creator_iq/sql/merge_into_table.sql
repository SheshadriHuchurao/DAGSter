-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:batch_table_name: DUMMY_BATCH
-- sqlfluff:templater:python:context:key_select: json_data:"Id"::VARCHAR AS x
-- sqlfluff:templater:python:context:keys_not_null: json_data:"Id" IS NOT NULL
-- sqlfluff:templater:python:context:key_columns: x
-- sqlfluff:templater:python:context:match_condition: target.x = source.x
-- sqlfluff:templater:python:context:source_key_columns: source.x
-- sqlfluff:templater:python:context:retrieved_at_key: _RetrievedAt

MERGE INTO {table_name} AS target
USING (
    SELECT
        {key_select},
        OBJECT_DELETE(json_data, '{retrieved_at_key}') AS payload,
        TRY_TO_TIMESTAMP_TZ(
            json_data:"{retrieved_at_key}"::VARCHAR
        ) AS retrieved_at
    FROM {batch_table_name}
    -- A NULL key never matches, so it would insert a new row on every run.
    WHERE {keys_not_null}
    -- Page-numbered endpoints can repeat a record across pages, and MERGE
    -- fails on a duplicate key. The copy read last wins on every run.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY {key_columns}
        ORDER BY _file_name DESC, _file_row DESC
    ) = 1
) AS source
    ON {match_condition}
WHEN MATCHED THEN
    UPDATE SET
        target.json_data = source.payload,
        target._retrieved_at = source.retrieved_at,
        target._loaded_at = CURRENT_TIMESTAMP(),
        target._is_deleted = FALSE
WHEN NOT MATCHED THEN INSERT (
    {key_columns}, json_data, _retrieved_at, _loaded_at, _is_deleted
) VALUES (
    {source_key_columns},
    source.payload,
    source.retrieved_at,
    CURRENT_TIMESTAMP(),
    FALSE
);
