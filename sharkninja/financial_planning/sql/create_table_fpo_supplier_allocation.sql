CREATE TABLE IF NOT EXISTS fpo_supplier_allocation (
    unique_key VARCHAR2,
    item VARCHAR2,
    full_supplier_name VARCHAR2,
    full_site_name VARCHAR2,
    incoterm VARCHAR2,
    country VARCHAR2,
    supplier_ytg_allocation_percent VARCHAR2,
    month NUMBER,
    year NUMBER,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name CHAR(60) NOT NULL
);
