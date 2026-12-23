-- sqlfluff:templater:python:context:batch_table_name: DUMMY_BATCH

-- TEMPORARY: the table lives only for this load's session, so a crashed run
-- leaves nothing behind. truncate_batch.sql empties it before each copy.
CREATE TEMPORARY TABLE IF NOT EXISTS {batch_table_name} (
    json_data VARIANT,
    _file_name VARCHAR,
    _file_row NUMBER,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
