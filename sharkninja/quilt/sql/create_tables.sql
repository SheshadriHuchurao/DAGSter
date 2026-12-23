-- Runs at the start of every load, so it must stay idempotent.

create table if not exists {runs_table} (
    run_id varchar not null,
    pipeline varchar,
    raw_data variant not null,
    source_filename varchar not null,
    _source_modified_at timestamp_ntz not null,
    _loaded_at timestamp_tz not null,
    _run_id varchar not null
);

comment on table {runs_table} is
'Quilt.AI analysis runs from S3, one row per delivered file. A resent run
adds a row: keep the latest _source_modified_at per run_id.';

comment on column {runs_table}.run_id is
'Quilt run identifier, from the file.';
comment on column {runs_table}.pipeline is
'Quilt pipeline that produced the run, for example trends or discourse.';
comment on column {runs_table}.raw_data is
'The whole run file, unmodified.';
comment on column {runs_table}.source_filename is
'Path of the delivered file. Its date folder is the delivery date.';
comment on column {runs_table}._source_modified_at is
'S3 last-modified time of the file, in UTC.';
comment on column {runs_table}._loaded_at is
'When this row was written to Snowflake.';
comment on column {runs_table}._run_id is
'Dagster run that loaded this row.';

create table if not exists {answers_table} (
    question_id varchar not null,
    raw_data variant not null,
    source_filename varchar not null,
    _source_modified_at timestamp_ntz not null,
    _loaded_at timestamp_tz not null,
    _run_id varchar not null
);

comment on table {answers_table} is
'Quilt.AI answers from S3, one row per delivered file. A resent answer
adds a row: keep the latest _source_modified_at per question_id.';

comment on column {answers_table}.question_id is
'Quilt question identifier, from qid in the file.';
comment on column {answers_table}.raw_data is
'The whole answer file, unmodified.';
comment on column {answers_table}.source_filename is
'Path of the delivered file. Its date folder is the delivery date.';
comment on column {answers_table}._source_modified_at is
'S3 last-modified time of the file, in UTC.';
comment on column {answers_table}._loaded_at is
'When this row was written to Snowflake.';
comment on column {answers_table}._run_id is
'Dagster run that loaded this row.';

create table if not exists {components_table} (
    component_id varchar not null,
    component_type varchar,
    run_id varchar,
    raw_data variant not null,
    source_filename varchar not null,
    _source_modified_at timestamp_ntz not null,
    _loaded_at timestamp_tz not null,
    _run_id varchar not null
);

comment on table {components_table} is
'Quilt.AI answer components from S3, one row per delivered file. A resent
file adds a row: keep the latest _source_modified_at per component_id.';

comment on column {components_table}.component_id is
'Quilt component identifier, from id in the file.';
comment on column {components_table}.component_type is
'Kind of component, from type in the file: run for an analysis run, or
the kind of evidence document.';
comment on column {components_table}.run_id is
'Quilt run identifier of a run component. NULL for an evidence document.';
comment on column {components_table}.raw_data is
'The whole component file, unmodified.';
comment on column {components_table}.source_filename is
'Path of the delivered file. Its date folder is the delivery date.';
comment on column {components_table}._source_modified_at is
'S3 last-modified time of the file, in UTC.';
comment on column {components_table}._loaded_at is
'When this row was written to Snowflake.';
comment on column {components_table}._run_id is
'Dagster run that loaded this row.';

create table if not exists {product_response_pools_table} (
    product_slug varchar not null,
    schema_version varchar,
    document_status varchar,
    raw_data variant not null,
    source_filename varchar not null,
    _source_modified_at timestamp_ntz not null,
    _loaded_at timestamp_tz not null,
    _run_id varchar not null
);

comment on table {product_response_pools_table} is
'Quilt.AI product response pools from S3, one row per file. A resent
file adds a row: keep the latest _source_modified_at per
source_filename.';

comment on column {product_response_pools_table}.product_slug is
'Quilt product slug, from product.slug in the file.';
comment on column {product_response_pools_table}.schema_version is
'Schema version of the response pool file, from schema_version.';
comment on column {product_response_pools_table}.document_status is
'Publication status of the response pool file, from document_status.';
comment on column {product_response_pools_table}.raw_data is
'The whole product response pool file, unmodified.';
comment on column {product_response_pools_table}.source_filename is
'Path of the delivered file. Its date folder is the delivery date.';
comment on column {product_response_pools_table}._source_modified_at is
'S3 last-modified time of the file, in UTC.';
comment on column {product_response_pools_table}._loaded_at is
'When Dagster wrote this row to Snowflake.';
comment on column {product_response_pools_table}._run_id is
'Dagster run that loaded this row.';
