-- One delivery's manifest row, inserted or updated. Every value arrives
-- as a SQL literal or NULL. A NULL metadata value keeps the earlier one.
--
-- Only a LOADED write changes a LOADED row: its rows are in the table.
-- Until then, the latest write wins.
--
-- A manual DISMISSED status stays against a QUARANTINED write.
--
-- Counts come from the write that sets the status. A held write keeps
-- the counts of the load.


MERGE INTO manifest AS target
USING (
    SELECT
        {attachment_key} AS attachment_key,
        {feed_id} AS feed_id,
        {status} AS status,
        {status_reason} AS status_reason,
        {candidate_feeds} AS candidate_feeds,
        {graph_message_id} AS graph_message_id,
        {internet_message_id} AS internet_message_id,
        {attachment_id} AS attachment_id,
        {attachment_name} AS attachment_name,
        {sender} AS sender,
        {matched_alias} AS matched_alias,
        {received_at}::TIMESTAMP_TZ AS received_at,
        {received_date}::DATE AS received_date,
        {size_bytes} AS size_bytes,
        {content_sha256} AS content_sha256,
        {raw_s3_uri} AS raw_s3_uri,
        {rows_loaded} AS rows_loaded,
        {rows_deleted} AS rows_deleted,
        {dagster_run_id} AS dagster_run_id
) AS source
    ON target.attachment_key = source.attachment_key
WHEN MATCHED AND (
    target.status = 'LOADED' AND source.status <> 'LOADED'
    OR target.status = 'DISMISSED' AND source.status = 'QUARANTINED'
) THEN
    UPDATE SET
        feed_id = coalesce(target.feed_id, source.feed_id),
        candidate_feeds
        = coalesce(source.candidate_feeds, target.candidate_feeds),
        internet_message_id = coalesce(
            source.internet_message_id, target.internet_message_id
        ),
        sender = coalesce(source.sender, target.sender),
        matched_alias = coalesce(source.matched_alias, target.matched_alias),
        size_bytes = coalesce(source.size_bytes, target.size_bytes),
        content_sha256 = coalesce(source.content_sha256, target.content_sha256),
        raw_s3_uri = coalesce(source.raw_s3_uri, target.raw_s3_uri),
        _updated_at = current_timestamp()
WHEN MATCHED THEN
    UPDATE SET
        feed_id = coalesce(source.feed_id, target.feed_id),
        status = source.status,
        status_reason = source.status_reason,
        candidate_feeds
        = coalesce(source.candidate_feeds, target.candidate_feeds),
        internet_message_id = coalesce(
            source.internet_message_id, target.internet_message_id
        ),
        sender = coalesce(source.sender, target.sender),
        matched_alias = coalesce(source.matched_alias, target.matched_alias),
        size_bytes = coalesce(source.size_bytes, target.size_bytes),
        content_sha256 = coalesce(source.content_sha256, target.content_sha256),
        raw_s3_uri = coalesce(source.raw_s3_uri, target.raw_s3_uri),
        rows_loaded = source.rows_loaded,
        rows_deleted = source.rows_deleted,
        dagster_run_id = source.dagster_run_id,
        _updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
    attachment_key, feed_id, status, status_reason, candidate_feeds,
    graph_message_id, internet_message_id, attachment_id, attachment_name,
    sender, matched_alias, received_at, received_date, size_bytes,
    content_sha256, raw_s3_uri, rows_loaded, rows_deleted, dagster_run_id,
    _loaded_at, _updated_at
) VALUES (
    source.attachment_key, source.feed_id, source.status,
    source.status_reason, source.candidate_feeds, source.graph_message_id,
    source.internet_message_id, source.attachment_id, source.attachment_name,
    source.sender, source.matched_alias, source.received_at,
    source.received_date, source.size_bytes, source.content_sha256,
    source.raw_s3_uri, source.rows_loaded, source.rows_deleted,
    source.dagster_run_id, current_timestamp(), current_timestamp()
);
