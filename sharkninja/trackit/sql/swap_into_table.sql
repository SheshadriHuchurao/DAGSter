-- Atomic swap: replace the entire live table with the validated staging
-- rows in a single statement, so the live table is never left empty or
-- partially written.

insert overwrite into {table_name}
select * from {staging_table};
