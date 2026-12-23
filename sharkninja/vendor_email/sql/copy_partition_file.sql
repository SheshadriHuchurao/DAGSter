-- FORCE loads the file again, because the transaction deleted its rows.
COPY INTO {table_name} ({columns})
FROM (
    SELECT {expressions}
    FROM @{stage_name}
)
FILES = ({object_name})
FILE_FORMAT = (SKIP_HEADER = 1, FIELD_OPTIONALLY_ENCLOSED_BY = '"')
FORCE = TRUE;
