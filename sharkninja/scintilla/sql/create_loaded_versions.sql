CREATE TABLE IF NOT EXISTS {versions_table} (
    table_name STRING NOT NULL,
    table_version NUMBER NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
