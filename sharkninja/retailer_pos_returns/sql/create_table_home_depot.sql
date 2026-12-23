CREATE TABLE IF NOT EXISTS home_depot (
    row_labels VARCHAR(500) NOT NULL,
    rtv_units INT NOT NULL,
    rtv_cost DECIMAL(18, 2) NOT NULL,
    rtv_cost_ly DECIMAL(18, 2),
    rtv_rate DECIMAL(18, 4),
    rtv_rate_ly DECIMAL(18, 4),
    _file_name VARCHAR(500) NOT NULL,
    _source_row_number INT NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (_file_name, _source_row_number)
);
