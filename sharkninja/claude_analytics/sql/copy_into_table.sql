-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:column_name: DUMMY_COLUMN
-- sqlfluff:templater:python:context:report_date: 2024-01-01
-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:key_id: DUMMY_KEY
-- sqlfluff:templater:python:context:secret_key: DUMMY_SECRET

COPY INTO {table_name} ({column_name}, _report_date, _loaded_at)
FROM (
    SELECT
        $1,
        '{report_date}'::DATE,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{report_date}/
)
CREDENTIALS = (AWS_KEY_ID = '{key_id}' AWS_SECRET_KEY = '{secret_key}')
FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE)
FORCE = TRUE
ON_ERROR = 'CONTINUE';
