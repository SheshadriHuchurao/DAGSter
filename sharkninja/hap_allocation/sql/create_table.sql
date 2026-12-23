-- One row per row of each extract. A key repeats across overlapping files.

-- Latest row per key: newest _source_file_at (UTC name time), then the latest
-- last_updated_at.

create table if not exists {table_name} (
    bu varchar not null,
    allocation_type varchar not null,
    period_type varchar not null,
    customer_code varchar not null,
    sku varchar not null,
    start_date date not null,
    quantity number(38, 0) not null,
    last_updated_at timestamp_tz not null,
    _source_file varchar not null,
    _source_file_at timestamp_ntz not null,
    _loaded_at timestamp_tz not null
);
