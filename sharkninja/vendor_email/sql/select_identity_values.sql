-- Only the lookback counts: older rows can hold another site's values.
-- The table and column come from the feed record, never from mail.


SELECT DISTINCT {column} AS identity_value
FROM {table}
WHERE
    {column} IS NOT NULL
    AND _received_at >= dateadd('day', -{lookback_days}, current_timestamp());
