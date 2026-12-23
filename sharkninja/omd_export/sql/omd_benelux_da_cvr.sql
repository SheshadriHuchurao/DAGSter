WITH dim_category AS (
    SELECT
        item_sub_category_dtc_global,
        MAX(item_category_dtc_global)
            AS item_category_dtc_global
    FROM prod.dim.item
    GROUP BY 1
),

forecasts AS (
    SELECT
        t.forecast_date AS date,
        t.country_name AS country,
        t.brand,
        d.item_category_dtc_global AS category,
        t.item_sub_category_dtc_global AS sub_cat,
        t.channel,
        SUM(t.sales_forecast_eur) AS sales_forecast_eur,
        SUM(t.sales_forecast_usd) AS sales_forecast_usd,
        SUM(t.cost_forecast_eur) AS cost_forecast_eur,
        SUM(t.cost_forecast_usd) AS cost_forecast_usd
    FROM prod.data_store.d2c_media_forecasts AS t
    LEFT JOIN dim_category AS d
        ON
            t.item_sub_category_dtc_global
            = d.item_sub_category_dtc_global
    WHERE
        t.country_name IN ('Belgium', 'Netherlands')
        AND t.forecast_date
        BETWEEN DATEADD(YEAR, -1, CURRENT_DATE)
        AND DATEADD(MONTH, 3, CURRENT_DATE)
    GROUP BY 1, 2, 3, 4, 5, 6
    HAVING
        SUM(t.sales_forecast) <> 0
        OR SUM(t.sales_forecast_usd) <> 0
        OR SUM(t.cost_forecast) <> 0
        OR SUM(t.cost_forecast_usd) <> 0
),

actuals AS (
    SELECT
        date,
        country,
        brand,
        category,
        sub_category AS sub_cat,
        ga_channels AS channel,
        SUM(pos_revenue) AS pos_revenue_eur,
        SUM(pos_revenue_usd) AS pos_revenue_usd,
        SUM(total_cost_inc_commission)
            AS cost_actual_eur,
        SUM(total_cost_inc_commission_usd)
            AS cost_actual_usd
    FROM
        prod.data_store.media_model_spend_pos_by_web_channel
    WHERE
        country IN ('Belgium', 'Netherlands')
        AND date
        BETWEEN DATEADD(YEAR, -1, CURRENT_DATE)
        AND DATEADD(MONTH, 3, CURRENT_DATE)
    GROUP BY 1, 2, 3, 4, 5, 6
    HAVING
        SUM(pos_revenue) <> 0
        OR SUM(pos_revenue_usd) <> 0
        OR SUM(total_cost_inc_commission) <> 0
        OR SUM(total_cost_inc_commission_usd) <> 0
),

web_metrics AS (
    SELECT
        event_date_regional AS date,
        item_category_dtc_global AS category,
        item_sub_category_dtc_global AS sub_cat,
        web_channel AS channel,
        CASE
            WHEN country_key = 'BEL' THEN 'Belgium'
            WHEN country_key = 'NLD'
                THEN 'Netherlands'
        END AS country,
        CASE
            WHEN brand = 'NINJA' THEN 'Ninja'
            WHEN brand = 'SHARK' THEN 'Shark'
        END AS brand,
        SUM(view_item_sessions)
            AS view_item_sessions,
        SUM(purchase_sessions) AS purchase_sessions
    FROM prod.data_store.d2c_web_item_events
    WHERE
        country_key IN ('BEL', 'NLD')
        AND event_date_regional
        BETWEEN DATEADD(YEAR, -1, CURRENT_DATE)
        AND DATEADD(MONTH, 3, CURRENT_DATE)
    GROUP BY 1, 2, 3, 4, 5, 6
    HAVING
        SUM(view_item_sessions) <> 0
        OR SUM(purchase_sessions) <> 0
)

SELECT
    COALESCE(
        web_metrics.date,
        forecasts.date,
        actuals.date
    ) AS date,
    COALESCE(
        web_metrics.country,
        forecasts.country,
        actuals.country
    ) AS country,
    COALESCE(
        web_metrics.brand,
        forecasts.brand,
        actuals.brand
    ) AS brand,
    COALESCE(
        web_metrics.category,
        forecasts.category,
        actuals.category
    ) AS category,
    COALESCE(
        web_metrics.sub_cat,
        forecasts.sub_cat,
        actuals.sub_cat
    ) AS sub_cat,
    COALESCE(
        web_metrics.channel,
        forecasts.channel,
        actuals.channel
    ) AS channel,

    -- Web metrics
    COALESCE(
        web_metrics.view_item_sessions, 0
    ) AS view_item_sessions,
    COALESCE(
        web_metrics.purchase_sessions, 0
    ) AS purchase_sessions,

    -- Forecasts
    COALESCE(
        forecasts.sales_forecast_eur, 0
    ) AS sales_forecast_eur,
    COALESCE(
        forecasts.sales_forecast_usd, 0
    ) AS sales_forecast_usd,
    COALESCE(
        forecasts.cost_forecast_eur, 0
    ) AS cost_forecast_eur,
    COALESCE(
        forecasts.cost_forecast_usd, 0
    ) AS cost_forecast_usd,

    -- Actuals
    COALESCE(
        actuals.pos_revenue_eur, 0
    ) AS pos_revenue_eur,
    COALESCE(
        actuals.pos_revenue_usd, 0
    ) AS pos_revenue_usd,
    COALESCE(
        actuals.cost_actual_eur, 0
    ) AS cost_actual_eur,
    COALESCE(
        actuals.cost_actual_usd, 0
    ) AS cost_actual_usd
FROM web_metrics
FULL OUTER JOIN forecasts
    ON
        web_metrics.date = forecasts.date
        AND web_metrics.country = forecasts.country
        AND web_metrics.brand = forecasts.brand
        AND web_metrics.category = forecasts.category
        AND web_metrics.sub_cat = forecasts.sub_cat
        AND web_metrics.channel = forecasts.channel
FULL OUTER JOIN actuals
    ON COALESCE(
        web_metrics.date, forecasts.date
    ) = actuals.date
    AND COALESCE(
        web_metrics.country, forecasts.country
    ) = actuals.country
    AND COALESCE(
        web_metrics.brand, forecasts.brand
    ) = actuals.brand
    AND COALESCE(
        web_metrics.category, forecasts.category
    ) = actuals.category
    AND COALESCE(
        web_metrics.sub_cat, forecasts.sub_cat
    ) = actuals.sub_cat
    AND COALESCE(
        web_metrics.channel, forecasts.channel
    ) = actuals.channel
ORDER BY 1, 2, 3, 4, 5, 6
