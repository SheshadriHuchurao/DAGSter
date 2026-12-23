-- Records an extract as loaded. After a load it runs inside the transaction
-- that load_file.sql opens, so the record and the append commit together.
merge into {history_table} as target
using (select '{s3_key}' as s3_key) as source
    on target.s3_key = source.s3_key
when matched then
    update set
        etag = '{etag}',
        _loaded_at = current_timestamp()
when not matched then
    insert (s3_key, etag)
    values ('{s3_key}', '{etag}');
