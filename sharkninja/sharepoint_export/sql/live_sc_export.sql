SELECT
    nickname AS "Nickname",
    region AS "Region",
    warehouse AS "Warehouse",
    category AS "Category",
    item AS "Item",
    forecast_status AS "Fcst Status",
    budget_status AS "Budget Status",
    fiscal_year AS "Fiscal Year",
    NULL AS "Fiscal Weeks",
    jan,
    feb,
    mar,
    apr,
    may,
    jun,
    jul,
    aug,
    sep,
    oct,
    nov,
    dec
FROM {Database}.financial_planning_share.live_sc_export
WHERE fiscal_year BETWEEN {YearFrom} AND {YearTo}
ORDER BY
    nickname,
    region,
    category,
    item,
    forecast_status,
    fiscal_year;
