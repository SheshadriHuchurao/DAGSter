SELECT MAX(table_version) AS recorded_version
FROM {versions_table}
WHERE table_name = '{table}';
