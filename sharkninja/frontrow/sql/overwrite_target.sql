-- Replaces the target with the newest snapshot in the landing table, for the
-- feeds the vendor delivers as a complete restatement rather than a dated
-- increment.
--
-- INSERT OVERWRITE, not DELETE then INSERT: the two-statement form autocommits
-- between them and leaves the target empty if the run dies in the window.
--
-- Scoped to the newest _source_modified_at rather than to this run, so a batch
-- stranded by a dead run is still loaded and an overlapping older run cannot
-- push a stale snapshot over a newer one. snapshot_versions.sql decides
-- whether this runs at all; sourcing an empty landing table here would empty
-- the target.

-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING
-- sqlfluff:templater:python:context:key_column_names: dummy_key
-- sqlfluff:templater:python:context:order_by: _source_modified_at DESC

INSERT OVERWRITE INTO {table_name} (
    {key_column_names},
    raw_data,
    source_filename,
    _source_modified_at,
    _loaded_at
)
WITH newest AS (
    SELECT max(_source_modified_at) AS version
    FROM {landing_table_name}
)

SELECT
    {key_column_names},
    raw_data,
    source_filename,
    _source_modified_at,
    _loaded_at
FROM {landing_table_name}
WHERE _source_modified_at = (SELECT newest.version FROM newest)
QUALIFY row_number() OVER (
    PARTITION BY {key_column_names}
    ORDER BY {order_by}
) = 1;
