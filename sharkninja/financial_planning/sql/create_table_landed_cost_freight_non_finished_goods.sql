CREATE TABLE IF NOT EXISTS landed_cost_freight_non_finished_goods (
    freight_type varchar,
    applicable_to varchar,
    factory_cost_lower_bound varchar,
    factory_cost_upper_bound varchar,
    total_freight_in_usd_unit varchar,
    start_month varchar,
    start_year varchar,
    end_month varchar,
    end_year varchar,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
