-- The conversation threads whose newest message is not yet stored, newest
-- activity first. A thread's messages are only ever written as a whole walk,
-- so "the newest message is stored" means "the thread is complete": one
-- question covers a thread never walked, a thread that has moved since, and a
-- thread whose last walk failed part-way.
--
-- One statement only. The script runner returns every row of every statement
-- as one flat list, so a second statement here would interleave its rows with
-- these and nothing downstream could tell them apart.
WITH threads AS (
    SELECT
        {list_column}:id::STRING AS conversation_id,
        {list_column}:latest_message:id::STRING AS latest_message_id,
        {list_column}:latest_message:create_time::NUMBER AS latest_activity
    FROM {list_table}
    WHERE {list_column}:id IS NOT NULL
),

-- No DISTINCT needed: a message stored twice multiplies only the rows the
-- join matches, and matched rows are exactly the ones the filter discards.
stored AS (
    SELECT {detail_column}:id::STRING AS message_id
    FROM {detail_table}
)

-- A thread with no latest message at all is selected too. None has been seen,
-- but leaving it out would hide such a thread for good, while walking it costs
-- one call that comes back empty.
--
-- Newest activity first, so a run cut short by the limit keeps the freshest
-- work. The table keeps conversations after they leave the capped list, so
-- older outstanding ones can wait behind newer work while runs are capped;
-- they stay selected and are walked once a run has room.
SELECT t.conversation_id
FROM threads AS t
LEFT JOIN stored AS s ON t.latest_message_id = s.message_id
WHERE
    t.latest_message_id IS NULL
    OR s.message_id IS NULL
ORDER BY t.latest_activity DESC NULLS LAST
LIMIT {limit}
