-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

SELECT DISTINCT ad_account_id
FROM {table_name}
ORDER BY ad_account_id;
