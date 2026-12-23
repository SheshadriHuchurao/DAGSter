-- Upserts one partition of engagement measures on
-- (search_id, country_scope, report_date). Mirrors
-- merge_analytics_into_table.sql; the two tables share a grain so they
-- join one-to-one. MERGE never deletes, so rows for a search later
-- dropped from ANALYTICS_SEARCH_IDS stay behind as history.

CREATE OR REPLACE TEMPORARY TABLE {engagement_load_buffer_table}
LIKE {engagement_table};

COPY INTO {engagement_load_buffer_table} (
    search_id,
    search_name,
    country_scope,
    report_date,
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
        $1:_retrieved_at::TIMESTAMP_TZ AS _retrieved_at,
        $1:json_data AS json_data,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{file_path}
)
FILE_FORMAT = (FORMAT_NAME = '{file_format}')
-- ABORT_STATEMENT rather than CONTINUE: a skipped bad row would make the
-- partition incomplete without any visible failure.
ON_ERROR = 'ABORT_STATEMENT';

MERGE INTO {engagement_table} AS target
USING (
    SELECT
        search_id,
        search_name,
        country_scope,
        report_date,
        _retrieved_at,
        json_data
    FROM {engagement_load_buffer_table}
    -- Guards against a repeated record making the MERGE non-deterministic.
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY search_id, country_scope, report_date
        ORDER BY _retrieved_at DESC
    ) = 1
) AS source
    ON
        target.search_id = source.search_id
        AND target.country_scope = source.country_scope
        AND target.report_date = source.report_date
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
    _retrieved_at,
    json_data,
    _loaded_at
)
VALUES (
    source.search_id,
    source.search_name,
    source.country_scope,
    source.report_date,
    source._retrieved_at,
    source.json_data,
    CURRENT_TIMESTAMP()
);
