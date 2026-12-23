-- The column list and the SELECT are positional: keep them in the same order.
COPY INTO {table_name} (
    country,
    product_line,
    optimized_kpi,
    _retrieved_at,
    request,
    json_data,
    _loaded_at
)
FROM (
    SELECT
        $1:country::STRING,
        $1:product_line::STRING,
        $1:optimized_kpi::STRING,
        $1:_retrieved_at::TIMESTAMP_TZ,
        $1:request AS request,
        $1:scenario AS json_data,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{file_path}
)
FILE_FORMAT = (FORMAT_NAME = '{file_format}')
-- No FORCE: each run writes a unique file path, so a step retry skips the
-- already-loaded file instead of duplicating rows.
ON_ERROR = 'ABORT_STATEMENT';
