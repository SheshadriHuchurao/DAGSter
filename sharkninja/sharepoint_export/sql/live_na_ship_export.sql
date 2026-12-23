WITH year_pivot AS (
    SELECT
        mapped_nickname,
        customer,
        region,
        warehouse,
        brand,
        category,
        subcategory,
        item,
        fiscal_quarter,
        fiscal_month,
        currency,
        {CteColumns}
    FROM {Database}.financial_planning_share.live_na_ship_export
    WHERE fiscal_year BETWEEN {YearFrom} AND {YearTo}
    GROUP BY
        mapped_nickname, customer, region, warehouse, brand, category,
        subcategory, item, fiscal_quarter, fiscal_month, currency
    HAVING
        {Condition}
)

SELECT
    mapped_nickname AS "Mapped Nickname",
    customer AS "Customer",
    region AS "Region",
    warehouse AS "Warehouse",
    brand AS "Brand",
    category AS "Category",
    subcategory AS "Subcat",
    item AS "Item",
    fiscal_quarter AS "Fiscal Qtr",
    fiscal_month AS "Fiscal Mon",
    currency AS "Currency",
    {FinalColumns}
FROM year_pivot
ORDER BY
    customer,
    region,
    item,
    fiscal_quarter,
    CASE fiscal_month
        WHEN 'Jan' THEN 1
        WHEN 'Feb' THEN 2
        WHEN 'Mar' THEN 3
        WHEN 'Apr' THEN 4
        WHEN 'May' THEN 5
        WHEN 'Jun' THEN 6
        WHEN 'Jul' THEN 7
        WHEN 'Aug' THEN 8
        WHEN 'Sep' THEN 9
        WHEN 'Oct' THEN 10
        WHEN 'Nov' THEN 11
        WHEN 'Dec' THEN 12
        WHEN 'Total' THEN 13
        ELSE 14
    END;
