CREATE TABLE IF NOT EXISTS brands_monthly_revised (
    reporting_product_group varchar2(200),
    sda_total_types varchar2(200),
    attribute_1 varchar2(200),
    attribute_2 varchar2(200),
    attribute_3 varchar2(200),
    attribute_4 varchar2(200),
    attribute_5 varchar2(200),
    channel_price_segment varchar2(200),
    brand varchar2(200),
    period varchar2(200),
    country varchar2(200),
    sales_value_lc number(38, 6),
    sales_units number(18, 6),
    unw_dist number(18, 6),
    wgt_dist number(18, 6),
    selling_shops number(18),
    _loaded_at timestamp_tz NOT NULL,
    _file_name char(44) NOT NULL
)
COMMENT = 'Created by asset gfk_monthly_snowflake_loaded in jobs
    gfk_monthly_de_mth_brand_ska_fc, gfk_monthly_de_mth_steamcleaner_brand_ska_fc, 
    gfk_monthly_fr_mth_brand_ska_fc, and gfk_monthly_gb_mth_brand_ska_fc'
ROW_TIMESTAMP = True; -- noqa: PRS
