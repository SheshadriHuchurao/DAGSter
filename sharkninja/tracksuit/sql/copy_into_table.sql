-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:stage_name: DUMMY_SCHEMA.DUMMY_STAGE
-- sqlfluff:templater:python:context:folder: funnel/2026-10-01/dummy-run

-- COPY maps the SELECT to the column list by position, so keep both orders.
COPY INTO {table_name} (
    _file_name,
    partition_period,
    category_view_id,
    requested_start_period,
    requested_end_period,
    resolved_start_period,
    resolved_end_period,
    smoothing,
    metric,
    filters,
    item,
    _retrieved_at,
    _run_id,
    _loaded_at
)
FROM (
    SELECT  -- noqa: ST06
        metadata$filename AS _file_name,
        $1:partition_period::DATE AS partition_period,
        $1:category_view_id::VARCHAR AS category_view_id,
        $1:requested_start_period::DATE AS requested_start_period,
        $1:requested_end_period::DATE AS requested_end_period,
        $1:resolved_start_period::DATE AS resolved_start_period,
        $1:resolved_end_period::DATE AS resolved_end_period,
        $1:smoothing::VARCHAR AS smoothing,
        $1:metric::VARCHAR AS metric,
        -- A JSON null would not match IS NULL, so load it as SQL NULL.
        STRIP_NULL_VALUE($1:filters) AS filters,
        $1:item::VARIANT AS item,
        $1:_retrieved_at::TIMESTAMP_TZ AS _retrieved_at,
        $1:_run_id::VARCHAR AS _run_id,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{folder}/
)
FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE)
-- No FORCE: each run has its own folder, so a retry skips the loaded files.
ON_ERROR = 'ABORT_STATEMENT';
