CREATE TABLE IF NOT EXISTS sku_and_package_relations (
    sku_id CHAR(11) NOT NULL,
    sku_code VARCHAR(50) NOT NULL,
    oem VARCHAR(50),
    material_type VARCHAR(100) NOT NULL,
    item_id VARCHAR(15) NOT NULL,
    component_name VARCHAR(100) NOT NULL,
    material_id INT NOT NULL,
    material VARCHAR(50) NOT NULL,
    weight VARCHAR(20),
    percent_recycled_content INT,
    quantity INT NOT NULL,
    unit_of_measure VARCHAR(10) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name CHAR(40) NOT NULL,
    PRIMARY KEY (sku_id, item_id, _file_name)
);
