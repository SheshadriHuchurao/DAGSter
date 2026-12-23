SELECT
    customer AS "Customer",
    nickname AS "Nickname",
    region AS "Region",
    warehouse AS "Warehouse",
    item AS "Item",
    forecast_status AS "Fcst Status",
    budget_status AS "Budget Status",
    fiscal_year AS "Fiscal Year",
    fiscal_month_name AS "Fiscal Mon",
    fiscal_month AS "Fiscal Month",
    fiscal_weeks AS "Fiscal Weeks",
    currency AS "Currency",
    ROUND(total_pos_forecast_with_proposed) AS "Total POS Fcst With Proposed",
    ROUND(total_pos_forecast_with_proposed_usd)
        AS "Total POS Fcst With Proposed (USD)",
    ROUND(total_pos_forecast_with_proposed_local_currency)
        AS "Total POS Fcst With Proposed (Local Currency)"
FROM {Database}.financial_planning_share.live_pos_export
WHERE fiscal_year BETWEEN {YearFrom} AND {YearTo}
ORDER BY
    region,
    customer,
    item,
    nickname,
    forecast_status,
    fiscal_year,
    CASE WHEN fiscal_month_name = 'Total' THEN 999 ELSE fiscal_month::INT END;
