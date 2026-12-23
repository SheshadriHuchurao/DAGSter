-- Opens the transaction that replaces a delivery's rows, so a re-run never
-- appends a second copy. The commit script ends it.
BEGIN;

DELETE FROM {table_name}
WHERE {scope};
