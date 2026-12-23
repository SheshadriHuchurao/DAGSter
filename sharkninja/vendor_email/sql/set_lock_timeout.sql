-- A load waits up to 10 minutes for its table's lock, then fails and
-- retries. Snowflake's default wait is 12 hours.
ALTER SESSION SET LOCK_TIMEOUT = 600;
