-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:column_name: DUMMY_COLUMN

CREATE TABLE IF NOT EXISTS {table_name} (
    {column_name} VARIANT,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
