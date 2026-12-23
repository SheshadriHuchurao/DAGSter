CREATE TABLE IF NOT EXISTS walmart_us (
    business_date DATE NOT NULL,
    walmart_calendar_week INT NOT NULL,
    walmart_calendar_month VARCHAR(7) NOT NULL,
    vendor_stock_id VARCHAR(500) NOT NULL,
    brand_name VARCHAR(100),
    walmart_item_number VARCHAR(50) NOT NULL,
    pos_quantity_this_year INT NOT NULL,
    pos_sales_this_year DECIMAL(18, 2) NOT NULL,
    total_store_customer_returns_quantity_defective_this_year INT NOT NULL,
    total_store_customer_returns_amount_defective_this_year DECIMAL(
        18, 2
    ) NOT NULL,
    store_returns_quantity_to_return_center_this_year INT NOT NULL,
    total_store_customer_returns_amount_this_year DECIMAL(18, 2) NOT NULL,
    total_store_customer_returns_quantity_this_year INT NOT NULL,
    _file_name VARCHAR(500) NOT NULL,
    _source_row_number INT NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (_file_name, _source_row_number)
);
