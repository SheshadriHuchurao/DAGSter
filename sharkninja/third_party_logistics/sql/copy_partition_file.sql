-- One file of a partition being replaced. FORCE, as its rows were just
-- deleted.
COPY INTO {table_name} ({columns})
FROM (
    SELECT {expressions}
    FROM @{stage_name}
)
FILES = ({object_name})
FILE_FORMAT = (SKIP_HEADER = 1, FIELD_OPTIONALLY_ENCLOSED_BY = '"')
FORCE = TRUE;
