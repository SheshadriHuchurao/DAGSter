-- Reduces the landing table to the newest load's rows, atomically.
--
-- `copy_file_into_table` appends this run's snapshot of the whole folder to
-- whatever the last run left behind, so between that COPY and this statement
-- the table holds both snapshots. This statement is what makes the load a
-- full replace, and it is one statement on purpose:
--
--  * TRUNCATE then COPY cannot be a transaction, because Snowflake commits
--    DDL implicitly. A failure in the window between them leaves the table
--    EMPTY rather than stale, and the sensor does not come back for it - its
--    cursor advanced when the run was requested. INSERT OVERWRITE truncates
--    and inserts in a single transaction, so no failure can empty the table.
--  * Two overlapping runs cannot corrupt each other. Each COPY appends a
--    complete snapshot under its own `_loaded_at` (one constant per load,
--    stamped by `_assemble_copy_into`), and each overwrite keeps whichever
--    snapshot is newest at the moment it runs. Whatever the interleaving,
--    the table ends as exactly one complete snapshot - so the schedule and
--    the sensor racing each other costs a wasted run, not a broken table.
--  * A COPY that loaded nothing - it matched no file, or Snowflake's load
--    metadata skipped a byte-identical re-upload of one already loaded,
--    which the removed TRUNCATE used to clear - reports success with zero
--    rows. The newest `_loaded_at` is then the previous run's, so this
--    keeps that snapshot rather than publishing an empty table. That is
--    also why a skipped copy is not a data problem: the S3 object is
--    byte-identical only when the workbooks are.
--
-- Reading the target inside its own overwrite is Snowflake's documented
-- de-duplication idiom: the SELECT sees the table as it was when the
-- statement began.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

INSERT OVERWRITE INTO {table_name}
SELECT loaded.*
FROM {table_name} AS loaded
WHERE loaded._loaded_at = (
    SELECT max(newest._loaded_at) FROM {table_name} AS newest
);
