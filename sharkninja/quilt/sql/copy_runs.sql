-- No FORCE: per-table load metadata skips loaded files
-- and reloads a file that Quilt overwrites.

-- SKIP_FILE stops one bad file from blocking a delivery.
-- The asset fails the run on any skipped file.

copy into {table} (
    run_id,
    pipeline,
    raw_data,
    source_filename,
    _source_modified_at,
    _loaded_at,
    _run_id
)
from (
    select
        $1:run_id::varchar,
        $1:pipeline::varchar,
        $1,
        metadata$filename,
        metadata$file_last_modified,
        current_timestamp() as _loaded_at,
        '{run_id}'
    from @{stage_name}
)
pattern = '{pattern}'
file_format = (type = 'JSON')
on_error = 'SKIP_FILE';
