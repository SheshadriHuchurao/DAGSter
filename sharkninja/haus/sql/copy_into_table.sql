-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:stage_name: DUMMY_SCHEMA.DUMMY_STAGE
-- sqlfluff:templater:python:context:file_path: DUMMY_PATH/DUMMY.json
-- sqlfluff:templater:python:context:file_format: DUMMY_SCHEMA.DUMMY_FORMAT
-- sqlfluff:templater:python:context:id_column: DUMMY_ID
-- sqlfluff:templater:python:context:data_column: DUMMY_COLUMN

COPY INTO {table_name} ({id_column}, {data_column}, _retrieved_at, _loaded_at)
FROM (
    SELECT
        $1:{id_column}::STRING,
        OBJECT_DELETE($1, '_retrieved_at') AS {data_column},
        $1:_retrieved_at::TIMESTAMP_TZ,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{file_path}
)
FILE_FORMAT = (FORMAT_NAME = '{file_format}')
-- No FORCE: each run writes a unique file path, so Snowflake's load history
-- lets every daily snapshot load once while skipping an already-loaded file on
-- a step retry (keeps the load idempotent - no duplicate rows). A full rebuild
-- from S3 (COPY the whole prefix) sets FORCE = TRUE explicitly instead.
ON_ERROR = 'ABORT_STATEMENT';
