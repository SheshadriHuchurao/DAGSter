-- sqlfluff:templater:python:context:Database: DUMMY_DB
SELECT
    YEAR(MAX(parent_consensus_date)) AS consensus_year,
    MONTH(MAX(parent_consensus_date)) AS consensus_month
FROM {Database}.dim.sales_forecast_history
WHERE consensus_type_id = 1
