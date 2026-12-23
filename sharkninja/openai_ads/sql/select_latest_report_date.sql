-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:ad_account_id: adacct_dummy

SELECT MAX(report_date) AS latest_report_date
FROM {table_name}
WHERE ad_account_id = '{ad_account_id}';
