CREATE TABLE IF NOT EXISTS landed_cost_us_specific_tariffs_base_duty (
    product varchar,
    model_family varchar,
    category varchar,
    sub_category varchar,
    us_tariff_code varchar,
    base_duty varchar,
    us_tariff_section_232_steel_aluminum_global_imports varchar,
    us_tariff_section_301_25_pct_l1_3_7_5_pct_l4a_cn_imports varchar,
    start_month varchar,
    start_year varchar,
    end_month varchar,
    end_year varchar,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
