-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:column_name: DUMMY_COLUMN
-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:run_folder: DUMMY_RUN

COPY INTO {table_name} ({column_name}, _loaded_at)
FROM (
    SELECT
        $1,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{run_folder}/
)
FILE_FORMAT = (TYPE = 'JSON' COMPRESSION = 'GZIP')
FORCE = TRUE
ON_ERROR = 'ABORT_STATEMENT';
