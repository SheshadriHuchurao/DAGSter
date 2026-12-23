-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING
-- sqlfluff:templater:python:context:run_id: dummy-run-id
-- sqlfluff:templater:python:context:retention_days: 7

-- Rows carry the run which copied them, so a run clears only its own batch and
-- two partitions of the same region cannot delete each other's uncommitted
-- rows. The age prune sweeps up whatever a crashed run left behind.

DELETE FROM {landing_table_name}
WHERE
    _run_id = '{run_id}'
    OR _loaded_at < dateadd('day', -{retention_days}, current_timestamp());
