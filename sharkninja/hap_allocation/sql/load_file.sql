-- Appends one staged extract. The client records the file and commits.

-- Rows are never updated or deleted: downstream keeps the latest row per key.

begin transaction;

insert into {table_name} (
    bu,
    allocation_type,
    period_type,
    customer_code,
    sku,
    start_date,
    quantity,
    last_updated_at,
    _source_file,
    _source_file_at,
    _loaded_at
)
select
    bu,
    allocation_type,
    period_type,
    customer_code,
    sku,
    cast(start_date as date) as start_date,
    cast(quantity as number(38, 0)) as quantity,
    cast(last_updated_at as timestamp_tz) as last_updated_at,
    _source_file,
    cast(_source_file_at as timestamp_ntz) as _source_file_at,
    current_timestamp() as _loaded_at
from {staging_table};
