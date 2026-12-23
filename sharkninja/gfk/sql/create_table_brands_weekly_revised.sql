CREATE TABLE IF NOT EXISTS brands_weekly_revised (
    domain_product_group VARCHAR NOT NULL,
    sda_total_types VARCHAR,
    power_type_or_basket VARCHAR,
    channel_or_price_band_or_shopping_mode VARCHAR,
    attribute_1 VARCHAR,
    attribute_2 VARCHAR,
    attribute_3 VARCHAR,
    attribute_4 VARCHAR,
    attribute_5 VARCHAR,
    channel_or_price_segment VARCHAR,
    brand VARCHAR NOT NULL,
    week CHAR(6) NOT NULL,
    country VARCHAR(50) NOT NULL,
    analytical_perspective VARCHAR(50),
    sales_value_lc FLOAT NOT NULL,
    sales_units FLOAT NOT NULL,
    unw_dist FLOAT,
    wgt_dist FLOAT,
    selling_shops FLOAT,
    _loaded_at TIMESTAMP_TZ
)
COMMENT = 'Created by asset brand_table in job gfk_weekly'
ROW_TIMESTAMP = True; -- noqa: PRS
