-- No FORCE = TRUE: Snowflake's per-table load metadata skips unchanged files
-- and reloads restated ones, so the pipeline follows the bucket without
-- assuming a cadence.
--
-- Both timestamps are supplied here rather than by a column DEFAULT.
-- _source_modified_at can only come from the file's metadata, and keeping
-- _loaded_at beside it means one statement accounts for both.

-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:stage_name: DUMMY_SCHEMA.DUMMY_STAGE
-- sqlfluff:templater:python:context:file_format_name: DUMMY_SCHEMA.DUMMY_FORMAT
-- sqlfluff:templater:python:context:key_column_names: dummy_key
-- sqlfluff:templater:python:context:key_column_sources: $1:DUMMY::varchar
-- sqlfluff:templater:python:context:run_id: dummy-run-id

COPY INTO {table_name} (
    {key_column_names},
    raw_data,
    source_filename,
    _source_modified_at,
    _loaded_at,
    _run_id
)
FROM (
    SELECT
        {key_column_sources},
        $1,
        metadata$filename,
        metadata$file_last_modified,
        current_timestamp() AS loaded_at,
        '{run_id}'
    FROM @{stage_name}
)
FILE_FORMAT = (FORMAT_NAME = '{file_format_name}')
-- Every dataset sends Parquet files only. The NA dsp-asin-perf prefix also
-- holds a 0-byte folder placeholder. This pattern excludes it.
PATTERN = '.*[.]parquet';
