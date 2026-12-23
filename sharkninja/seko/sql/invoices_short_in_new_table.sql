-- After a swap, a late load can leave rows in the old table. This query
-- names the invoices involved, so the operator knows which runs to repeat.

WITH old_rows AS (
    SELECT
        _file_name,
        count(*) AS row_total
    FROM {old_table}
    GROUP BY _file_name
),

new_rows AS (
    SELECT
        _file_name,
        count(*) AS row_total
    FROM {new_table}
    GROUP BY _file_name
)

SELECT
    old_rows._file_name,
    old_rows.row_total - coalesce(new_rows.row_total, 0) AS rows_short
FROM old_rows
LEFT JOIN new_rows ON old_rows._file_name = new_rows._file_name
WHERE old_rows.row_total > coalesce(new_rows.row_total, 0)
ORDER BY old_rows._file_name;
