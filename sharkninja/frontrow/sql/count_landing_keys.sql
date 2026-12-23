-- Counts the arriving batch on the landing table, before the load dedupes it.
-- It has to be the landing table: the MERGE reduces its source to one row per
-- key, so the target holds one row per key by construction and counting there
-- could never fail.
--
-- One GROUP BY rather than a second SELECT DISTINCT, which was a full extra
-- scan per feed per run. Grouping is also what makes a duplicated NULL key
-- visible, where count(DISTINCT ...) would skip it.
--
-- Every aggregate is coalesced: an empty landing table yields no rows to
-- aggregate, and sum() over nothing is NULL rather than 0.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:key_column_names: dummy_key
-- sqlfluff:templater:python:context:null_key_predicate: dummy_key IS NULL
-- sqlfluff:templater:python:context:run_id: dummy-run-id

WITH per_key AS (
    SELECT
        count(*) AS rows_in_key,
        count_if({null_key_predicate}) AS null_key_rows_in_key,
        count_if(_run_id = '{run_id}') AS run_rows_in_key
    FROM {table_name}
    GROUP BY {key_column_names}
)

SELECT
    coalesce(sum(rows_in_key), 0) AS total_rows,
    count(*) AS distinct_keys,
    coalesce(sum(null_key_rows_in_key), 0) AS null_key_rows,
    coalesce(sum(run_rows_in_key), 0) AS run_rows
FROM per_key;
