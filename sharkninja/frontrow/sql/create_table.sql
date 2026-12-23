-- _loaded_at is the tracking column AGENTS.md requires on every table: when
-- this pipeline wrote the row, TIMESTAMP_TZ from current_timestamp().
--
-- _source_modified_at is the S3 object's last-modified time and says which
-- version of a restated file a row came from. TIMESTAMP_NTZ because that is
-- what metadata$file_last_modified returns -- a naive value already in UTC,
-- which a TIMESTAMP_TZ column would shift by the session offset.

-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:key_column_definitions: dummy_key VARCHAR

CREATE TABLE IF NOT EXISTS {table_name} (
    {key_column_definitions},
    raw_data VARIANT,
    source_filename VARCHAR,
    _source_modified_at TIMESTAMP_NTZ NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
