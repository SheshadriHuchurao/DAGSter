-- sqlfluff:templater:python:context:schema_name: DUMMY_SCHEMA
-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:file_format: DUMMY_FORMAT

CREATE SCHEMA IF NOT EXISTS {schema_name};

-- One row per ad per day, in the account timezone and currency. Ratios are
-- fractions. NULL means unavailable, not zero.
CREATE TABLE IF NOT EXISTS {table_name} (
    ad_account_id VARCHAR NOT NULL,
    report_date DATE NOT NULL,
    ad_id VARCHAR NOT NULL,
    ad_account_name VARCHAR,
    campaign_id VARCHAR,
    campaign_name VARCHAR,
    campaign_status VARCHAR,
    ad_group_id VARCHAR,
    ad_group_name VARCHAR,
    ad_group_status VARCHAR,
    ad_name VARCHAR,
    ad_title VARCHAR,
    ad_status VARCHAR,
    ad_review_status VARCHAR,
    impressions NUMBER(38, 0),
    clicks NUMBER(38, 0),
    spend NUMBER(38, 6),
    ctr NUMBER(38, 6),
    cpc NUMBER(38, 6),
    cpm NUMBER(38, 6),
    conversions NUMBER(38, 0),
    cpa NUMBER(38, 6),
    post_click_cvr NUMBER(38, 6),
    order_created_attributed_sales NUMBER(38, 6),
    order_created_attributed_sales_currency VARCHAR,
    order_created_roas NUMBER(38, 6),
    start_time TIMESTAMP_TZ,
    end_time TIMESTAMP_TZ,
    timezone VARCHAR,
    _retrieved_at TIMESTAMP_TZ NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL
);

-- Each staged file is one JSON array of insight rows.
CREATE FILE FORMAT IF NOT EXISTS {file_format}
TYPE = JSON
STRIP_OUTER_ARRAY = TRUE;
