-- Opens the transaction that replaces a partition's rows, so a re-run or a
-- changed resend never appends a second copy, and an empty resend clears
-- them. `copy_partition_file.sql` loads each file and
-- `commit_partition_rows.sql` ends it.
BEGIN;

DELETE FROM {table_name}
WHERE {scope};
