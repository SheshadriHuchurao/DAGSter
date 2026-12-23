-- sqlfluff:templater:python:context:Database: DUMMY_DB
-- sqlfluff:templater:python:context:ConsensusYear: 2026
SELECT *
FROM {Database}.FINANCIAL_PLANNING_SHARE.CONSENSUS_SC_EXPORT
WHERE "Fiscal Year" BETWEEN {ConsensusYear} AND ({ConsensusYear} + 1)
