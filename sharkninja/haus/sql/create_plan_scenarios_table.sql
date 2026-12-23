CREATE SCHEMA IF NOT EXISTS {schema_name};

CREATE FILE FORMAT IF NOT EXISTS {file_format}
TYPE = 'JSON'
STRIP_OUTER_ARRAY = TRUE;

CREATE TABLE IF NOT EXISTS {table_name} (
    country STRING,
    product_line STRING,
    optimized_kpi STRING,
    request VARIANT,
    json_data VARIANT,
    _retrieved_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
