-- Replaces a date's files in one transaction, so a re-run or a changed
-- resend never appends a second copy. FORCE, as the rows were just deleted.
BEGIN;

DELETE FROM {table_name}
WHERE _file_name IN ({file_names});

COPY INTO {table_name} ({columns}, _loaded_at, _file_name)
FROM (
    SELECT
        {positions},
        metadata$start_scan_time AS _loaded_at,
        split_part(metadata$filename, '/', -2) AS _file_name
    FROM @{stage_name}
)
FILES = ({object_list})
FILE_FORMAT = (SKIP_HEADER = 1, FIELD_OPTIONALLY_ENCLOSED_BY = '"')
FORCE = TRUE;

COMMIT;
