-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING
-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:stage_path: 2024-01-01/run/phase
-- sqlfluff:templater:python:context:run_id: dummy-run-id
-- sqlfluff:templater:python:context:key_id: DUMMY_KEY
-- sqlfluff:templater:python:context:secret_key: DUMMY_SECRET

COPY INTO {landing_table_name} (review, _loaded_at, _run_id)
FROM (
    SELECT
        $1,
        CURRENT_TIMESTAMP() AS _loaded_at,
        '{run_id}' AS _run_id
    FROM @{stage_name}/{stage_path}/
)
CREDENTIALS = (AWS_KEY_ID = '{key_id}' AWS_SECRET_KEY = '{secret_key}')
FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE)
FORCE = TRUE
ON_ERROR = 'ABORT_STATEMENT';
