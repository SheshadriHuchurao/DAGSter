SELECT
    account,
    DATEADD(DAY, 1, MAX(date)) AS next_date
FROM sales_by_zip
GROUP BY account
ORDER BY account;
