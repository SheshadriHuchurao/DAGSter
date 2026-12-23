-- sqlfluff:templater:python:context:schema_name: DUMMY_SCHEMA
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:key_columns_ddl: dummy_id VARCHAR NOT NULL

CREATE SCHEMA IF NOT EXISTS {schema_name};

-- json_data holds the full API record, so new API fields need no change here.
-- Rows the API stops returning are flagged in _is_deleted, never removed.
CREATE TABLE IF NOT EXISTS {table_name} (
    {key_columns_ddl},
    json_data VARIANT NOT NULL,
    _retrieved_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _is_deleted BOOLEAN NOT NULL DEFAULT FALSE
);
