CREATE TABLE IF NOT EXISTS global_temporary_discounts (
    unique_key varchar2(500),
    sku varchar2(100),
    supplier_full_name varchar2(300),
    supplier_site varchar2(100),
    incoterm varchar2(100),
    temp_discount_usd_per_unit number(18, 8),
    usd_rmb_fx_rate number(18, 8),
    temp_discount_rmb_unit number(18, 8),
    month number(2),
    year number(4),
    _loaded_at timestamp_tz NOT NULL,
    _file_name char(60) NOT NULL
);
