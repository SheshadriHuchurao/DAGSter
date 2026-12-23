-- Columns come from the CSV header, so the table takes its shape from the
-- staged file rather than a declared schema.
create table if not exists {table_name} as
select
    *,
    cast(current_timestamp() as timestamp_tz) as {loaded_at_column}
from {staging_table}
limit 0;

alter table {table_name} modify column {loaded_at_column} set not null;
