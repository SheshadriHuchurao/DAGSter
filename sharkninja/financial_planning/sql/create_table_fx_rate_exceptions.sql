CREATE TABLE IF NOT EXISTS fx_rate_exceptions (
    rpt_month varchar,
    rpt_year varchar,
    purpose varchar,
    supplier varchar,
    item_category varchar,
    sku varchar,
    month varchar,
    planning_fx_rate_override varchar,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
