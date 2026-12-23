create table if not exists {history_table} (
    s3_key varchar not null,
    file_source varchar not null,
    table_name varchar not null,
    etag varchar not null,
    _loaded_at timestamp_tz not null default current_timestamp()
);
