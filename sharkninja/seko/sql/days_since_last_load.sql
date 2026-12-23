-- Days since this carrier's invoices last loaded, measured against the
-- load before this run's. See seko.md for why the bound is the run's
-- start time rather than the newest load.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:run_started_at: DUMMY_TIMESTAMP

SELECT
    datediff('day', max(loaded._loaded_at), current_timestamp())
        AS days_stale
FROM {table_name} AS loaded
WHERE loaded._loaded_at < '{run_started_at}';
