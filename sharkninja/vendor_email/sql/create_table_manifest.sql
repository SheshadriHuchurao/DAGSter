-- One row per delivery, with its latest status. Mailbox retention goes by
-- receipt time, not by this table. `moved_to_deleted_items_at` stays NULL.


CREATE TABLE IF NOT EXISTS manifest (
    attachment_key VARCHAR NOT NULL,
    feed_id VARCHAR,
    status VARCHAR NOT NULL,
    status_reason VARCHAR,
    candidate_feeds VARCHAR,
    graph_message_id VARCHAR NOT NULL,
    internet_message_id VARCHAR,
    attachment_id VARCHAR NOT NULL,
    attachment_name VARCHAR NOT NULL,
    sender VARCHAR,
    matched_alias VARCHAR,
    received_at TIMESTAMP_TZ NOT NULL,
    received_date DATE NOT NULL,
    size_bytes NUMBER(38, 0),
    content_sha256 VARCHAR,
    raw_s3_uri VARCHAR,
    rows_loaded NUMBER(38, 0),
    rows_deleted NUMBER(38, 0),
    dagster_run_id VARCHAR NOT NULL,
    moved_to_deleted_items_at TIMESTAMP_TZ,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _updated_at TIMESTAMP_TZ NOT NULL
);
