-- How long since this feed last ingested a file, from Snowflake's COPY history
-- for the landing table rather than from rows in the target. Two cases the
-- target cannot represent:
--
--   * FrontRow sometimes delivers a file with no rows -- na_media did so on 13
--     consecutive report dates. The prefix is alive, nothing lands, and the
--     target's max(_loaded_at) does not move.
--   * A retried run copies nothing, the first attempt having marked those
--     files loaded, so any signal from that run alone reads as silence.
--
-- The COPY event is recorded either way, so this is durable across retries and
-- honest about empty deliveries. It also works for the products feeds, which
-- carry no report date at all.
--
-- current_timestamp(), not sysdate(): last_load_time is TIMESTAMP_LTZ, so both
-- sides sit in the session's frame. Elsewhere _loaded_at is NTZ in UTC and
-- sysdate() is the right counterpart.

-- sqlfluff:templater:python:context:landing_table_name: DUMMY_LANDING
-- sqlfluff:templater:python:context:lookback_days: 14

SELECT datediff('day', max(last_load_time), current_timestamp()) AS days_stale
FROM table(
    information_schema.copy_history(
        table_name => '{landing_table_name}',
        start_time => dateadd('day', -{lookback_days}, current_timestamp())
    )
);
