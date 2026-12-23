-- The newest snapshot sitting in the landing table, against the one the
-- target already holds. The caller overwrites only when the landing side is
-- strictly newer, which is what makes the overwrite safe in two cases the
-- run id cannot distinguish:
--
--   * A run which died between its COPY and its load stranded a batch, and
--     COPY will never offer those files again. Its version is newer than the
--     target's, so the next run picks it up instead of ignoring it forever.
--   * Two overlapping runs. Whichever loads second sees the other's newer
--     snapshot already in the target and declines, rather than replacing it
--     with the older one it copied itself.

-- sqlfluff:templater:python:context:table_name: DUMMY_SCHEMA.DUMMY_TABLE
-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING

WITH landing AS (
    SELECT max(_source_modified_at) AS version
    FROM {landing_table_name}
),

target AS (
    SELECT max(_source_modified_at) AS version
    FROM {table_name}
)

SELECT
    landing.version AS landing_version,
    target.version AS target_version
FROM landing
CROSS JOIN target;
