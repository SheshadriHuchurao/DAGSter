CREATE TABLE IF NOT EXISTS sku_and_component_relations (
    sku_id CHAR(11) NOT NULL,
    sku_code VARCHAR(50) NOT NULL,
    oem VARCHAR(50),
    component_id VARCHAR(15) NOT NULL,
    component_name VARCHAR(100) NOT NULL,
    material_id INT NOT NULL,
    material_category VARCHAR(20),
    material_sub_category VARCHAR(100),
    material_grade VARCHAR(100),
    weight VARCHAR(50),
    quantity INT NOT NULL,
    unit_of_measure VARCHAR(10) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name CHAR(42) NOT NULL,
    PRIMARY KEY (sku_id, component_id, _file_name)
);
