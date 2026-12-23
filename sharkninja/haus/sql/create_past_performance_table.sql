CREATE SCHEMA IF NOT EXISTS {schema_name};

CREATE FILE FORMAT IF NOT EXISTS {file_format}
TYPE = 'JSON'
STRIP_OUTER_ARRAY = TRUE;

CREATE TABLE IF NOT EXISTS {table_name} (
    country STRING,
    product_line STRING,
    kpi STRING,
    request VARIANT,
    json_data VARIANT,
    _retrieved_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL
);


COMMENT ON TABLE {table_name} IS
'Haus past performance, from POST /v1/past-performance. Grain: one row per
country x product_line model, KPI and run (_retrieved_at). Append-only, so take
the latest _retrieved_at for the current state. Channels are nested in
json_data, keyed by name.';

COMMENT ON COLUMN {table_name}.country IS
'Country of the Haus model (US, GB).';
COMMENT ON COLUMN {table_name}.product_line IS
'Product line of the Haus model, for example cordless.';
COMMENT ON COLUMN {table_name}.kpi IS
'KPI the request was made for. One KPI per request.';
COMMENT ON COLUMN {table_name}.request IS
'Raw JSON request body sent to Haus: start_date, end_date, kpis, country and
product_line.';
COMMENT ON COLUMN {table_name}.json_data IS
'Raw JSON response: channels keyed by name with daily and total spend and
returns, iroas and cpia, plus KPI totals.';
COMMENT ON COLUMN {table_name}._retrieved_at IS
'Timestamp when the response was requested from Haus.';
COMMENT ON COLUMN {table_name}._loaded_at IS
'Timestamp when the row was loaded into Snowflake.';
