-- Scratch space: holds one batch mid-run, sits at zero rows between runs.
--
-- TRANSIENT: no Fail-safe storage, which would bill for rows the same run
-- deletes minutes later. The target table stays permanent, being the raw
-- store.
--
-- IF NOT EXISTS, never a replace: replacing the table discards Snowflake's
-- COPY load metadata, so the next run would re-copy the feed's whole history.
--
-- _run_id: lets a run delete only the rows it copied, so two overlapping runs
-- cannot wipe each other's batch.

-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:key_column_definitions: dummy_key VARCHAR

CREATE TRANSIENT TABLE IF NOT EXISTS {table_name} (
    {key_column_definitions},
    raw_data VARIANT,
    source_filename VARCHAR,
    _source_modified_at TIMESTAMP_NTZ NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _run_id VARCHAR NOT NULL
);
