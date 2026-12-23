-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:files: 'dummy_file.csv'

COPY INTO {table_name}
FROM @{stage_name}
FILES = ({files})  -- noqa: PRS
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
FILE_FORMAT = (
    PARSE_HEADER = TRUE,
    FIELD_OPTIONALLY_ENCLOSED_BY = '"',
    ERROR_ON_COLUMN_COUNT_MISMATCH = false
);

UPDATE {table_name}
SET _loaded_at = CURRENT_TIMESTAMP()
WHERE _loaded_at IS null;
