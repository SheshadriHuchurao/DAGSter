-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:report_date: 2024-01-01

DELETE FROM {table_name}
WHERE _report_date = '{report_date}'::DATE;
