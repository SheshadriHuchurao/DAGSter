CREATE TABLE IF NOT EXISTS {table_name} (
    {column_definitions},
    _table_version NUMBER,
    _source_file STRING,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
