-- The CSV options proven on every Kyra export. MULTI_LINE and
-- ESCAPE_UNENCLOSED_FIELD keep Snowflake's defaults. Each run replaces it, so
-- changes apply.

-- sqlfluff:templater:python:context:file_format_name: DUMMY_FORMAT

CREATE OR REPLACE FILE FORMAT {file_format_name}
TYPE = CSV
PARSE_HEADER = TRUE
FIELD_OPTIONALLY_ENCLOSED_BY = '"'
TRIM_SPACE = TRUE
NULL_IF = ('', 'NULL')
ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE;
