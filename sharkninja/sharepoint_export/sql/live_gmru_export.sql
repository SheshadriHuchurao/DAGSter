SELECT
    customer AS "Customer",
    region AS "Region",
    nickname AS "Nickname",
    warehouse AS "Warehouse",
    item AS "Item",
    forecast_status AS "Fcst Status",
    budget_status AS "Budget Status",
    fiscal_year AS "Fiscal Year",
    fiscal_month_name AS "Fiscal Mon",
    fiscal_month AS "Fiscal Month",
    fiscal_weeks AS "Fiscal Weeks",
    currency AS "Currency",
    ROUND(total_shipment_forecast_with_proposed)
        AS "Total Shipment Fcst With Proposed",
    ROUND(total_shipment_forecast_with_proposed_usd)
        AS "Total Shipment Fcst With Proposed (USD)",
    ROUND(total_shipment_forecast_with_proposed_local_currency)
        AS "Total Shipment Fcst With Proposed (Local Currency)"
FROM {Database}.financial_planning_share.live_gmru_export
WHERE fiscal_year BETWEEN {YearFrom} AND {YearTo}
ORDER BY
    customer,
    region,
    warehouse,
    item,
    nickname,
    forecast_status,
    fiscal_year,
    CASE WHEN fiscal_month_name = 'Total' THEN 999 ELSE fiscal_month::INT END;
