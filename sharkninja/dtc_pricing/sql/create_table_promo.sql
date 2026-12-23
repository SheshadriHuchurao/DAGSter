CREATE TABLE IF NOT EXISTS promo (
    sku VARCHAR(50) NOT NULL,
    site_sku VARCHAR(50) NOT NULL,
    country CHAR(2) NOT NULL,
    currency_code CHAR(3) NOT NULL,
    online_from DATE NOT NULL,
    online_to DATE NOT NULL,
    net_price NUMBER(20, 2) NOT NULL,
    excel_cell_color_is_blue BOOLEAN NOT NULL,
    excel_cell_color_type VARCHAR(20) NOT NULL,
    excel_cell_color_rgb CHAR(8),
    excel_cell_color_theme INTEGER,
    excel_cell_color_tint FLOAT NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (site_sku, country, online_from, _loaded_at)
);
