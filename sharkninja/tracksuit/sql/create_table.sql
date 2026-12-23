-- sqlfluff:templater:python:context:schema_name: DUMMY_SCHEMA
-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE

CREATE SCHEMA IF NOT EXISTS {schema_name};

-- item keeps the whole API row, so a new Tracksuit field needs no change.
-- Every run appends a snapshot. The pipeline never updates or removes a row.
CREATE TABLE IF NOT EXISTS {table_name} (
    _file_name VARCHAR NOT NULL,
    partition_period DATE NOT NULL,
    category_view_id VARCHAR,
    requested_start_period DATE,
    requested_end_period DATE,
    resolved_start_period DATE,
    resolved_end_period DATE,
    smoothing VARCHAR,
    metric VARCHAR,
    filters VARIANT,
    item VARIANT NOT NULL,
    _retrieved_at TIMESTAMP_TZ NOT NULL,
    _run_id VARCHAR NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
