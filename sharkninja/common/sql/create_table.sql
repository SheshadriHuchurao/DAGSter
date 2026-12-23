CREATE FILE FORMAT IF NOT EXISTS tsv_format
TYPE = csv
PARSE_HEADER = true
FIELD_OPTIONALLY_ENCLOSED_BY = '"'
FIELD_DELIMITER = '\t'
ERROR_ON_COLUMN_COUNT_MISMATCH = false;

CREATE TABLE IF NOT EXISTS {data_set_name}
USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(
        INFER_SCHEMA(
            location => '@the_stage',
            file_format => 'tsv_format',
            files => '{file}'
        )
    )
);

ALTER TABLE {data_set_name}
ADD COLUMN IF NOT EXISTS _loaded_at TIMESTAMP_TZ;

ALTER TABLE {data_set_name}
MODIFY COLUMN _loaded_at SET NOT NULL;
