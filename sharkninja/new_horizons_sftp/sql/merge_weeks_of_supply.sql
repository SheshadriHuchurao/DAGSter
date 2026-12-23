-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:batch_table: DUMMY_SCHEMA.DUMMY_BATCH
-- sqlfluff:templater:python:context:stage_name: DUMMY_SCHEMA.DUMMY_STAGE
-- sqlfluff:templater:python:context:file_path: DUMMY_DIR/DUMMY.csv
-- sqlfluff:templater:python:context:file_format: DUMMY_SCHEMA.DUMMY_FORMAT
-- sqlfluff:templater:python:context:today_et: '2026-01-01'

CREATE OR REPLACE TEMPORARY TABLE {batch_table} LIKE {table_name};

COPY INTO {batch_table}
FROM @{stage_name}/{file_path}
FILE_FORMAT = (FORMAT_NAME = '{file_format}')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
ON_ERROR = 'ABORT_STATEMENT';

DELETE FROM {table_name}
WHERE
    DATE(
        CONVERT_TIMEZONE(
            'UTC', 'America/New_York', {table_name}.INGEST_TIMESTAMP
        )
    ) = {today_et};

INSERT INTO {table_name}
SELECT DISTINCT *
FROM {batch_table};
