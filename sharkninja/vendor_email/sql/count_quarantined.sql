-- Deliveries still quarantined in the lookback window. A later load or a
-- manual DISMISSED status removes a delivery from the count.


SELECT count(*) AS quarantined
FROM manifest
WHERE
    status = 'QUARANTINED'
    AND received_at >= dateadd('day', -{lookback_days}, current_timestamp());
