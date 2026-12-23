CREATE TABLE IF NOT EXISTS non_srm_item_cost (
    unique_key varchar(500),
    sku varchar2(200),
    supplier_full_name varchar2(200),
    supplier_site varchar2(200),
    incoterm varchar2(50),
    cost_source varchar2(200),
    last_updated varchar2(200),
    npd_factory_cost number(18, 6),
    standard_fx number(18, 6),
    p_l_fx number(18, 6),
    purchasing_fx number(18, 6),
    month number(8),
    year number(8),
    _loaded_at timestamp_tz NOT NULL,
    _file_name char(60) NOT NULL
);
