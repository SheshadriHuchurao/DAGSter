-- Run at the head of every chain, so it must stay idempotent.

CREATE SCHEMA IF NOT EXISTS {schema_name};

CREATE FILE FORMAT IF NOT EXISTS {file_format}
TYPE = 'JSON'
STRIP_OUTER_ARRAY = TRUE;

CREATE TABLE IF NOT EXISTS {searches_table} (
    search_id STRING,
    search_name STRING,
    json_data VARIANT,
    _retrieved_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL
);

CREATE TABLE IF NOT EXISTS {analytics_table} (
    search_id STRING,
    search_name STRING,
    country_scope STRING,
    report_date DATE,
    json_data VARIANT,
    _retrieved_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL
);

CREATE TABLE IF NOT EXISTS {engagement_table} (
    search_id STRING,
    search_name STRING,
    country_scope STRING,
    report_date DATE,
    json_data VARIANT,
    _retrieved_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL
);

CREATE TABLE IF NOT EXISTS {top_analytics_table} (
    search_id STRING,
    search_name STRING,
    country_scope STRING,
    report_date DATE,
    analytic_type STRING,
    json_data VARIANT,
    _retrieved_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL
);

COMMENT ON TABLE {searches_table} IS
'Meltwater saved searches, from GET /v3/searches. Grain: one row per saved
search per run, keyed by (search_id, _retrieved_at). Append-only, so a search
appears once per run - take the latest _retrieved_at per search_id for the
current list. Loaded by Dagster asset meltwater_searches_snowflake.';

COMMENT ON COLUMN {searches_table}.search_id IS
'Meltwater saved-search id, stored as a string.';
COMMENT ON COLUMN {searches_table}.search_name IS
'Search name as it stood at the time of the run.';
COMMENT ON COLUMN {searches_table}.json_data IS
'Raw unmodified API payload for the search.';
COMMENT ON COLUMN {searches_table}._retrieved_at IS
'When Meltwater was called for this data. One value shared by every row in a
run, so it also distinguishes runs in this append-only table. Use this to
judge how fresh the data is; _loaded_at only says when the row was written.';
COMMENT ON COLUMN {searches_table}._loaded_at IS
'When this row was written to Snowflake. Normally seconds after
_retrieved_at, but later if a load was retried or replayed from S3 without
re-fetching. Use _retrieved_at for data freshness, this for pipeline activity.';

COMMENT ON TABLE {analytics_table} IS
'Meltwater daily Listening metrics, from GET /v3/analytics per search. Grain:
one row per (search_id, country_scope, report_date), which is also the MERGE
key, so re-running a day replaces its rows rather than duplicating them.
Loaded by Dagster asset meltwater_analytics_snowflake.';

COMMENT ON COLUMN {analytics_table}.search_id IS
'Meltwater saved-search id, stored as a string.';
COMMENT ON COLUMN {analytics_table}.search_name IS
'Search name as it stood at the time of the run.';
COMMENT ON COLUMN {analytics_table}.country_scope IS
'ALL for the unfiltered pull, or an ISO 3166-1 alpha-2 market code. The market
rows do not sum to the ALL row, because ALL also covers the rest of the world
and documents with no country.';
COMMENT ON COLUMN {analytics_table}.report_date IS
'The UTC day the metrics describe, and the Dagster partition key. Distinct
from the two timestamps: on a backfill this stays the day being measured
while both timestamps carry the day the backfill ran.';
COMMENT ON COLUMN {analytics_table}.json_data IS
'Raw unmodified API payload: volume, time_series, top_countries,
top_languages, sentiment and unique_authors.';
COMMENT ON COLUMN {analytics_table}._retrieved_at IS
'When Meltwater was called for this data. One value shared by every row in a
run. Use this to judge how fresh the numbers are; _loaded_at only says when
the row was written. Refreshed whenever the MERGE updates the row.';
COMMENT ON COLUMN {analytics_table}._loaded_at IS
'When this row was last written to Snowflake. Reset by every MERGE, so
re-running a partition overwrites it and the earlier attempt is no longer
visible here - the S3 history still has it.';

COMMENT ON TABLE {engagement_table} IS
'Meltwater daily engagement measures, from the custom analytics endpoint.
Grain: one row per (search_id, country_scope, report_date), which is also the
MERGE key, so re-running a day replaces its rows rather than duplicating them.
Loaded by Dagster asset meltwater_engagement_snowflake.';

COMMENT ON COLUMN {engagement_table}.search_id IS
'Meltwater saved-search id, stored as a string.';
COMMENT ON COLUMN {engagement_table}.search_name IS
'Search name as it stood at the time of the run.';
COMMENT ON COLUMN {engagement_table}.country_scope IS
'ALL for the unfiltered pull, or an ISO 3166-1 alpha-2 market code. The market
rows do not sum to the ALL row, because ALL also covers the rest of the world
and documents with no country.';
COMMENT ON COLUMN {engagement_table}.report_date IS
'The UTC day the measures describe, and the Dagster partition key. Distinct
from the two timestamps: on a backfill this stays the day being measured
while both timestamps carry the day the backfill ran.';
COMMENT ON COLUMN {engagement_table}.json_data IS
'document_count plus an analysis object holding all 12 engagement measures,
each with sum, avg, min and max. The endpoint allows only 3 measures per call,
so this is reassembled from 4 responses; the values are unmodified. Do not add
likes and shares to get engagement - engagement is already the total across
every interaction type.';
COMMENT ON COLUMN {engagement_table}._retrieved_at IS
'When Meltwater was called for this data. One value shared by every row in a
run. Use this to judge how fresh the numbers are; _loaded_at only says when
the row was written. Refreshed whenever the MERGE updates the row.';
COMMENT ON COLUMN {engagement_table}._loaded_at IS
'When this row was last written to Snowflake. Reset by every MERGE, so
re-running a partition overwrites it and the earlier attempt is no longer
visible here - the S3 history still has it.';

COMMENT ON TABLE {top_analytics_table} IS
'Meltwater daily top-N breakdowns. Grain: one row per
(search_id, country_scope, report_date, analytic_type), which is also the
MERGE key. Loaded by Dagster asset meltwater_top_analytics_snowflake.';

COMMENT ON COLUMN {top_analytics_table}.search_id IS
'Meltwater saved-search id, stored as a string.';
COMMENT ON COLUMN {top_analytics_table}.search_name IS
'Search name as it stood at the time of the run.';
COMMENT ON COLUMN {top_analytics_table}.country_scope IS
'ALL, or an ISO 3166-1 alpha-2 market code. Markets do not sum to ALL.';
COMMENT ON COLUMN {top_analytics_table}.analytic_type IS
'Which of the seven breakdowns this row holds. Always filter on it.';
COMMENT ON COLUMN {top_analytics_table}.report_date IS
'The UTC day the breakdown describes, and the Dagster partition key.';
COMMENT ON COLUMN {top_analytics_table}.json_data IS
'document_count plus a top-N list, which does not add up to it. Shape varies
by analytic_type; the top_platforms, top_publications and top_influencers
rows are unwrapped from the API result object and add a dimension field.';
COMMENT ON COLUMN {top_analytics_table}._retrieved_at IS
'When Meltwater was called. One value per run; use it to judge freshness.';
COMMENT ON COLUMN {top_analytics_table}._loaded_at IS
'When this row was last written to Snowflake. Reset by every MERGE.';
