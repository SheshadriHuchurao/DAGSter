-- DELETE, not TRUNCATE: TRUNCATE discards the COPY load metadata, which would
-- re-ingest every file in the stage.
--
-- Rows carry the run which copied them, so a run clears only its own and
-- overlapping materializations cannot delete each other's uncommitted batch.
-- The age prune measures _loaded_at rather than _source_modified_at, which is
-- the vendor's write time and can be a year old on a file copied seconds ago.

-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:run_id: dummy-run-id
-- sqlfluff:templater:python:context:retention_days: 7

DELETE FROM {table_name}
WHERE
    _run_id = '{run_id}'
    OR _loaded_at < dateadd('day', -{retention_days}, current_timestamp());
