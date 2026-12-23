-- POSITIONAL match: reordering either list without the other silently loads
-- values into the wrong columns.
COPY INTO {searches_table} (
    search_id,
    search_name,
    _retrieved_at,
    json_data,
    _loaded_at
)
FROM (
    SELECT
        $1:search_id::STRING AS search_id,
        $1:search_name::STRING AS search_name,
        $1:_retrieved_at::TIMESTAMP_TZ AS _retrieved_at,
        $1:json_data AS json_data,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{file_path}
)
FILE_FORMAT = (FORMAT_NAME = '{file_format}')
-- No FORCE: unique path per run, so load history keeps the append idempotent.
ON_ERROR = 'ABORT_STATEMENT';
