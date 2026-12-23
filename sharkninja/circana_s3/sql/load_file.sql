-- A changed file replaces its own earlier rows; other files are untouched,
-- so every delivery stays in the landing table. Rows are matched on the full
-- S3 URI, as file names can repeat across the us/, canada/ and mexico/
-- prefixes.
begin transaction;

delete from {table_name}
where {raw_filename_column} = '{raw_filename}';

insert into {table_name} ({column_list}, {loaded_at_column})
select
    {column_list},
    current_timestamp() as {loaded_at_column}
from {staging_table};

merge into {history_table} as target
using (
    select
        '{s3_key}' as s3_key,
        '{table_name_literal}' as table_name
) as source
    on
        target.s3_key = source.s3_key
        and target.table_name = source.table_name
when matched then
    update set
        etag = '{etag}',
        file_source = '{file_source}',
        _loaded_at = current_timestamp()
when not matched then
    insert (s3_key, file_source, table_name, etag)
    values (
        '{s3_key}',
        '{file_source}',
        '{table_name_literal}',
        '{etag}'
    );

commit;
