CREATE TABLE IF NOT EXISTS landed_cost_royalties (
    royalty_type varchar,
    category varchar,
    subcategory_if_needed varchar,
    royalty_key varchar,
    sku_if_needed varchar,
    royalty_in_usd_unit varchar,
    start_month varchar,
    start_year varchar,
    end_month varchar,
    end_year varchar,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
