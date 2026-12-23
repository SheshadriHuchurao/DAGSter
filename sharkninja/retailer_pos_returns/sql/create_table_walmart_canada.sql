CREATE TABLE IF NOT EXISTS walmart_canada (
    wm_week INT NOT NULL,
    vendor_stk_nbr VARCHAR(500) NOT NULL,
    pos_sales DECIMAL(18, 2) NOT NULL,
    pos_qty INT NOT NULL,
    cust_def_qty INT NOT NULL,
    cust_def_cost DECIMAL(18, 2) NOT NULL,
    str_rc_qty INT NOT NULL,
    str_dc_claim_retail DECIMAL(18, 2) NOT NULL,
    total_customer_item_return INT NOT NULL,
    total_customer_return_cost DECIMAL(18, 2),
    _file_name VARCHAR(500) NOT NULL,
    _source_row_number INT NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (_file_name, _source_row_number)
);
