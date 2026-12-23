CREATE TABLE IF NOT EXISTS landed_cost_overhead (
    applicable_to varchar,
    category varchar,
    cost_in_usd_unit varchar,
    start_month varchar,
    start_year varchar,
    end_month varchar,
    end_year varchar,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
