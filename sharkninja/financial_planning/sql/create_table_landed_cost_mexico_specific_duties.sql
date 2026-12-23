CREATE TABLE IF NOT EXISTS landed_cost_mexico_specific_duties (
    product varchar,
    model_family varchar,
    category varchar,
    sub_category varchar,
    global_tariff_code varchar,
    origin_cn_hk_th_kh_id_kr varchar,
    origin_vn_my varchar,
    start_month varchar,
    start_year varchar,
    end_month varchar,
    end_year varchar,
    _row_number number NOT NULL,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
