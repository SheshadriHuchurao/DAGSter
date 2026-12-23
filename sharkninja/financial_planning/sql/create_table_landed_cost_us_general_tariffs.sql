CREATE TABLE IF NOT EXISTS landed_cost_us_general_tariffs (
    type varchar,
    origin varchar,
    origin_country_code varchar,
    destination varchar,
    tariff_rate_in_pct varchar,
    start_month varchar,
    start_year varchar,
    end_month varchar,
    end_year varchar,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
