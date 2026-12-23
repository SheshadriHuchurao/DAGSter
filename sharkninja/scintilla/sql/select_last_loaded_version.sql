-- A run with no changed rows records its version only in the versions table.
-- An empty table gives NULL, so the next run loads every file.
SELECT
    IFF(
        MAX(_table_version) IS NULL,
        NULL,
        GREATEST(
            MAX(_table_version),
            COALESCE(
                (
                    SELECT MAX(v.table_version)
                    FROM {versions_table} AS v
                    WHERE v.table_name = '{table}'
                ),
                0
            )
        )
    ) AS last_loaded_version
FROM {table_name};
