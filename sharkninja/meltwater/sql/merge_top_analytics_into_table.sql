-- Upserts one partition of top-N breakdowns on
-- (search_id, country_scope, report_date, analytic_type). Mirrors
-- merge_analytics_into_table.sql, one row deeper: analytic_type splits each
-- analytics row into seven. MERGE never deletes, so rows for a search later
-- dropped from ANALYTICS_SEARCH_IDS stay behind as history.

CREATE OR REPLACE TEMPORARY TABLE {top_analytics_load_buffer_table}
LIKE {top_analytics_table};

COPY INTO {top_analytics_load_buffer_table} (
    search_id,
    search_name,
    country_scope,
    report_date,
    analytic_type,
    _retrieved_at,
    json_data,
    _loaded_at
)
FROM (
    SELECT
        $1:search_id::STRING AS search_id,
        $1:search_name::STRING AS search_name,
        $1:country_scope::STRING AS country_scope,
        $1:report_date::DATE AS report_date,
        $1:analytic_type::STRING AS analytic_type,
        $1:_retrieved_at::TIMESTAMP_TZ AS _retrieved_at,
        $1:json_data AS json_data,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{file_path}
)
FILE_FORMAT = (FORMAT_NAME = '{file_format}')
-- ABORT_STATEMENT rather than CONTINUE: a skipped bad row would make the
-- partition incomplete without any visible failure.
ON_ERROR = 'ABORT_STATEMENT';

MERGE INTO {top_analytics_table} AS target
USING (
    SELECT
        search_id,
        search_name,
        country_scope,
        report_date,
        analytic_type,
        _retrieved_at,
        json_data
    FROM {top_analytics_load_buffer_table}
    -- Guards against a repeated record making the MERGE non-deterministic.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY search_id, country_scope, report_date, analytic_type
        ORDER BY _retrieved_at DESC
    ) = 1
) AS source
    ON
        target.search_id = source.search_id
        AND target.country_scope = source.country_scope
        AND target.report_date = source.report_date
        AND target.analytic_type = source.analytic_type
WHEN MATCHED THEN
    UPDATE SET
        target.search_name = source.search_name,
        target.json_data = source.json_data,
        target._retrieved_at = source._retrieved_at,
        target._loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    search_id,
    search_name,
    country_scope,
    report_date,
    analytic_type,
    _retrieved_at,
    json_data,
    _loaded_at
)
VALUES (
    source.search_id,
    source.search_name,
    source.country_scope,
    source.report_date,
    source.analytic_type,
    source._retrieved_at,
    source.json_data,
    CURRENT_TIMESTAMP()
);
