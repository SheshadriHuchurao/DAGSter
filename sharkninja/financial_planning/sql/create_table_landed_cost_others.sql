CREATE TABLE IF NOT EXISTS landed_cost_others (
    type varchar,
    unit varchar,
    product_type varchar,
    ship_type varchar,
    cost_in_usd_unit varchar,
    start_month varchar,
    start_year varchar,
    end_month varchar,
    end_year varchar,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
