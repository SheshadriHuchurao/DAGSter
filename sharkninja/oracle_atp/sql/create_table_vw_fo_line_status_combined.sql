CREATE TABLE IF NOT EXISTS vw_fo_line_status_combined (
    order_number VARCHAR(250),
    fulfillment_order_number VARCHAR(50) NOT NULL,
    line_number VARCHAR(250) NOT NULL,
    sku VARCHAR(250),
    fulfillmentorderitemid__c VARCHAR(250) NOT NULL PRIMARY KEY,
    source_region VARCHAR(4),
    exportedtoerp VARCHAR(3),
    order_total NUMBER(18, 2),
    update_date TIMESTAMP_NTZ(6) NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL
);
