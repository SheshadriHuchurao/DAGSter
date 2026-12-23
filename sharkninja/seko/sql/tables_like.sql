-- Finds backups and unfinished builds, to report them and to finish an
-- interrupted swap. The code reads the columns by position.

SELECT
    table_name,
    row_count,
    comment
FROM information_schema.tables
WHERE
    table_schema = current_schema()
    AND table_name ILIKE '{name_pattern}'
ORDER BY table_name;
