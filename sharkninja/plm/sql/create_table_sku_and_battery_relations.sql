CREATE TABLE IF NOT EXISTS sku_and_battery_relations (
    sku_id CHAR(11) NOT NULL,
    sku_code VARCHAR(50) NOT NULL,
    oem VARCHAR(20),
    battery_id CHAR(11) NOT NULL,
    battery_weight VARCHAR(20),
    quantity INT NOT NULL,
    unit_of_measure VARCHAR(20) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name CHAR(40) NOT NULL,
    PRIMARY KEY (sku_id, battery_id, _file_name)
);
