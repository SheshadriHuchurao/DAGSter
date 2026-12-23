CREATE TABLE IF NOT EXISTS container_quantity (
    sku varchar2(200),
    type varchar2(200),
    data_source varchar2(200),
    last_updated varchar2(200),
    container_quantity number(8),
    month number(8),
    year number(8),
    _loaded_at timestamp_tz NOT NULL,
    _file_name char(60) NOT NULL
);
