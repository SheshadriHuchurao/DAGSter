COPY INTO {table_name} (
    {column_names}, _table_version, _source_file, _loaded_at
)
FROM (
    SELECT
        {column_selects},
        {table_version} AS _table_version,
        metadata$filename AS _source_file,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{run_path}/
)
-- Without logical types, Walmart's timestamps load as wrong numbers.
-- SQLFluff 3.3 cannot parse USE_LOGICAL_TYPE, so the line has a noqa.
FILE_FORMAT = (TYPE = 'PARQUET' USE_LOGICAL_TYPE = TRUE) -- noqa: PRS
-- A retry reuses its run's folder. Load history would skip those files.
FORCE = TRUE
ON_ERROR = 'ABORT_STATEMENT';
