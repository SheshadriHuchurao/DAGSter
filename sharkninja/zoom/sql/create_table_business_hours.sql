CREATE TABLE IF NOT EXISTS business_hours (
    business_hour_id VARCHAR NOT NULL,
    business_hour_name VARCHAR,
    timezone VARCHAR,
    account_default BOOLEAN,
    queues_count INT,
    flows_count INT,
    hour_type INT,
    custom_hours ARRAY,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (business_hour_id, _loaded_at)
);
