CREATE TABLE IF NOT EXISTS fpo_supplier (
    suppliers_full_name VARCHAR(255),
    suppliers_site VARCHAR(100),
    country VARCHAR(3),
    concat_suppliers_name_and_site VARCHAR(100),
    concat_nickname VARCHAR(100),
    fpo_supplier_nickname VARCHAR(100),
    fpo_supplier_site VARCHAR(100),
    bridge_supplier_nickname VARCHAR(100),
    supplier_group VARCHAR(100),
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name CHAR(60) NOT NULL
);
