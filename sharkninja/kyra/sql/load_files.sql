-- SKIP_FILE loads a file whole or not at all, as a half-loaded snapshot
-- would make dbt soft-delete posts. A file in the table loaded in full.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:file_format_name: DUMMY_FORMAT
-- sqlfluff:templater:python:context:file_list: NULL

-- The table decides what is loaded, so Snowflake must not skip files
-- older than its 64-day load history as uncertain.
COPY INTO {table_name}
FROM @{stage_name}
FILES = ({file_list})  -- noqa: PRS
FILE_FORMAT = (FORMAT_NAME = '{file_format_name}')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (
    _file_name = metadata$filename,
    _file_last_modified = metadata$file_last_modified,
    _loaded_at = metadata$start_scan_time
)
LOAD_UNCERTAIN_FILES = TRUE
ON_ERROR = SKIP_FILE;
