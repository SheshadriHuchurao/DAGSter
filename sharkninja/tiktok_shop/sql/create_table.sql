create schema if not exists {schema_name};
create table if not exists {table_name} (
    {column_name} variant,
    _loaded_at timestamp_tz default current_timestamp() not null
);
