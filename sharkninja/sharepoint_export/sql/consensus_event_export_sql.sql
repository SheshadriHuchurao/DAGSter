-- sqlfluff:templater:python:context:Database: DUMMY_DB
SELECT main.*
FROM {Database}.financial_planning_share.consensus_event_export AS main
WHERE main.consensus_date = (
    SELECT MAX(sub.consensus_date)
    FROM {Database}.financial_planning_share.consensus_event_export AS sub
)
