-- sqlfluff:templater:python:context:Database: DUMMY_DB
-- sqlfluff:templater:python:context:ConsensusYear: 2026
-- sqlfluff:templater:python:context:ConsensusMonth: 1
SELECT *
FROM {Database}.FINANCIAL_PLANNING_SHARE.CONSENSUS_NA_SHIP_EXPORT
WHERE
    CONSENSUS_YEAR = {ConsensusYear}
    AND CONSENSUS_MONTH = {ConsensusMonth}
