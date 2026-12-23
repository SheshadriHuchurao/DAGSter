-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:stage_name: DUMMY_SCHEMA.DUMMY_STAGE
-- sqlfluff:templater:python:context:file_path: DUMMY_DIR/DUMMY.csv
-- sqlfluff:templater:python:context:file_format: DUMMY_SCHEMA.DUMMY_FORMAT

COPY INTO {table_name}
FROM @{stage_name}/{file_path}
FILE_FORMAT = (FORMAT_NAME = '{file_format}')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
ON_ERROR = 'ABORT_STATEMENT';
