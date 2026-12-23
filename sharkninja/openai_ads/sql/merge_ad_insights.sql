-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:file_path: dummy-run/ad_insights.json.gz
-- sqlfluff:templater:python:context:file_format: DUMMY_FORMAT
-- sqlfluff:templater:python:context:retrieved_at: DUMMY_TIMESTAMP

-- Recent days update on each run as their conversions settle. MERGE never
-- deletes, so days past the five-year API reach stay.
MERGE INTO {table_name} AS target
USING (
    SELECT
        $1:ad_account_id::VARCHAR AS ad_account_id,
        $1:readable_time::DATE AS report_date,
        $1:ad_id::VARCHAR AS ad_id,
        $1:ad_account_name::VARCHAR AS ad_account_name,
        $1:campaign_id::VARCHAR AS campaign_id,
        $1:campaign_name::VARCHAR AS campaign_name,
        $1:campaign_status::VARCHAR AS campaign_status,
        $1:ad_group_id::VARCHAR AS ad_group_id,
        $1:ad_group_name::VARCHAR AS ad_group_name,
        $1:ad_group_status::VARCHAR AS ad_group_status,
        $1:ad_name::VARCHAR AS ad_name,
        $1:ad_title::VARCHAR AS ad_title,
        $1:ad_status::VARCHAR AS ad_status,
        $1:ad_review_status::VARCHAR AS ad_review_status,
        $1:impressions::NUMBER(38, 0) AS impressions,
        $1:clicks::NUMBER(38, 0) AS clicks,
        $1:spend::NUMBER(38, 6) AS spend,
        $1:ctr::NUMBER(38, 6) AS ctr,
        $1:cpc::NUMBER(38, 6) AS cpc,
        $1:cpm::NUMBER(38, 6) AS cpm,
        $1:conversions::NUMBER(38, 0) AS conversions,
        $1:cpa::NUMBER(38, 6) AS cpa,
        $1:post_click_cvr::NUMBER(38, 6) AS post_click_cvr,
        -- Sales can arrive as an unrounded decimal string. The cast parses it.
        $1:order_created_attributed_sales::NUMBER(38, 6)
            AS order_created_attributed_sales,
        $1:order_created_attributed_sales_currency::VARCHAR
            AS order_created_attributed_sales_currency,
        $1:order_created_roas::NUMBER(38, 6) AS order_created_roas,
        -- Epoch seconds bounding the day in the account's timezone.
        TO_TIMESTAMP_TZ($1:start_time::NUMBER) AS start_time,
        TO_TIMESTAMP_TZ($1:end_time::NUMBER) AS end_time,
        $1:timezone::VARCHAR AS timezone,
        '{retrieved_at}'::TIMESTAMP_TZ AS _retrieved_at
    FROM @{stage_name}/{file_path} (FILE_FORMAT => '{file_format}')
) AS source
    ON
        target.ad_account_id = source.ad_account_id
        AND target.report_date = source.report_date
        AND target.ad_id = source.ad_id
-- Restated values differ between reads. The newest read must win in any
-- finish order. A retried older run must not undo it.
WHEN MATCHED AND source._retrieved_at >= target._retrieved_at THEN
    UPDATE SET
        target.ad_account_name = source.ad_account_name,
        target.campaign_id = source.campaign_id,
        target.campaign_name = source.campaign_name,
        target.campaign_status = source.campaign_status,
        target.ad_group_id = source.ad_group_id,
        target.ad_group_name = source.ad_group_name,
        target.ad_group_status = source.ad_group_status,
        target.ad_name = source.ad_name,
        target.ad_title = source.ad_title,
        target.ad_status = source.ad_status,
        target.ad_review_status = source.ad_review_status,
        target.impressions = source.impressions,
        target.clicks = source.clicks,
        target.spend = source.spend,
        target.ctr = source.ctr,
        target.cpc = source.cpc,
        target.cpm = source.cpm,
        target.conversions = source.conversions,
        target.cpa = source.cpa,
        target.post_click_cvr = source.post_click_cvr,
        target.order_created_attributed_sales
        = source.order_created_attributed_sales,
        target.order_created_attributed_sales_currency
        = source.order_created_attributed_sales_currency,
        target.order_created_roas = source.order_created_roas,
        target.start_time = source.start_time,
        target.end_time = source.end_time,
        target.timezone = source.timezone,
        target._retrieved_at = source._retrieved_at,
        target._loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    ad_account_id,
    report_date,
    ad_id,
    ad_account_name,
    campaign_id,
    campaign_name,
    campaign_status,
    ad_group_id,
    ad_group_name,
    ad_group_status,
    ad_name,
    ad_title,
    ad_status,
    ad_review_status,
    impressions,
    clicks,
    spend,
    ctr,
    cpc,
    cpm,
    conversions,
    cpa,
    post_click_cvr,
    order_created_attributed_sales,
    order_created_attributed_sales_currency,
    order_created_roas,
    start_time,
    end_time,
    timezone,
    _retrieved_at,
    _loaded_at
) VALUES (
    source.ad_account_id,
    source.report_date,
    source.ad_id,
    source.ad_account_name,
    source.campaign_id,
    source.campaign_name,
    source.campaign_status,
    source.ad_group_id,
    source.ad_group_name,
    source.ad_group_status,
    source.ad_name,
    source.ad_title,
    source.ad_status,
    source.ad_review_status,
    source.impressions,
    source.clicks,
    source.spend,
    source.ctr,
    source.cpc,
    source.cpm,
    source.conversions,
    source.cpa,
    source.post_click_cvr,
    source.order_created_attributed_sales,
    source.order_created_attributed_sales_currency,
    source.order_created_roas,
    source.start_time,
    source.end_time,
    source.timezone,
    source._retrieved_at,
    CURRENT_TIMESTAMP()
);
