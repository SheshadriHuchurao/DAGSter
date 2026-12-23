-- sqlfluff:templater:python:context:batch_table_name: DUMMY_BATCH
-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:folder: 2026-01-01

COPY INTO {batch_table_name} (json_data, _file_name, _file_row, _loaded_at)
FROM (
    SELECT
        $1,
        metadata$filename AS _file_name,
        metadata$file_row_number AS _file_row,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{folder}/
)
FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE)
ON_ERROR = 'ABORT_STATEMENT';
