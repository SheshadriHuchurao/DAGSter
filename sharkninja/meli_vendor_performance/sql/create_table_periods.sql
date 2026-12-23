CREATE TABLE IF NOT EXISTS periods (
    site_id VARCHAR(10) NOT NULL,
    vendor_id NUMBER(38, 0) NOT NULL,
    week_start DATE NOT NULL,
    week_end DATE NOT NULL,
    report_date DATE NOT NULL,
    generated_at TIMESTAMP_TZ,
    period_id VARCHAR(10) NOT NULL,
    period_name VARCHAR(20),
    start_date DATE,
    end_date DATE,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (site_id, vendor_id, week_start, period_id)
);
