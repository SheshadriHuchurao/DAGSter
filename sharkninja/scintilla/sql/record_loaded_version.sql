MERGE INTO {versions_table} AS v
USING (
    SELECT
        '{table}' AS table_name,
        {table_version} AS table_version
) AS s
    ON v.table_name = s.table_name
-- The recorded version never goes back, so an older run cannot lower it.
WHEN MATCHED AND s.table_version >= v.table_version THEN
    UPDATE SET
        v.table_version = s.table_version,
        v._loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (table_name, table_version, _loaded_at)
    VALUES (s.table_name, s.table_version, CURRENT_TIMESTAMP());
