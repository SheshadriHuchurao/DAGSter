CREATE TABLE IF NOT EXISTS landed_cost_kitting (
    key varchar,
    kitted_item varchar,
    line varchar,
    type varchar,
    quantity_basis varchar,
    quantity varchar,
    sku varchar,
    notes varchar,
    start_month varchar,
    start_year varchar,
    end_month varchar,
    end_year varchar,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);
