-- Appends one run's entitlement snapshot for one site.
-- Append-only rather than MERGE: the row count is trivial (16 categories per
-- market) and keeping every run makes an entitlement change auditable, which
-- matters because the categories drive what Sales-Listings pulls.

COPY INTO {categories_table} (
    site_id,
    category_id,
    category_name,
    original_name,
    _retrieved_at,
    path_from_root,
    json_data,
    _loaded_at
)
FROM (
    SELECT
        $1:site_id::STRING AS site_id,
        $1:category_id::STRING AS category_id,
        $1:category_name::STRING AS category_name,
        $1:original_name::STRING AS original_name,
        $1:_retrieved_at::TIMESTAMP_TZ AS _retrieved_at,
        $1:path_from_root AS path_from_root,
        $1:json_data AS json_data,
        CURRENT_TIMESTAMP() AS _loaded_at
    FROM @{stage_name}/{file_path}
)
FILE_FORMAT = (FORMAT_NAME = '{file_format}')
-- ABORT_STATEMENT rather than CONTINUE: a skipped bad row would leave the
-- entitlement snapshot incomplete without any visible failure, and the
-- snapshot is what the listings fan-out is checked against.
ON_ERROR = 'ABORT_STATEMENT';
