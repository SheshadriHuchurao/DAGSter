CREATE TABLE IF NOT EXISTS fx_rate_assumptions (
    rpt_month varchar,
    rpt_year varchar,
    purpose varchar,
    month varchar,
    planning_fx_rate varchar,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
