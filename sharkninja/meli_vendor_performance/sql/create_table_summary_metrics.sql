CREATE TABLE IF NOT EXISTS summary_metrics (
    site_id VARCHAR(10) NOT NULL,
    vendor_id NUMBER(38, 0) NOT NULL,
    week_start DATE NOT NULL,
    week_end DATE NOT NULL,
    report_date DATE NOT NULL,
    generated_at TIMESTAMP_TZ,
    metric_name VARCHAR(50) NOT NULL,
    period_id VARCHAR(10) NOT NULL,
    raw_value VARCHAR(50),
    numeric_value NUMBER(38, 6),
    is_percent BOOLEAN NOT NULL,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    PRIMARY KEY (site_id, vendor_id, week_start, metric_name, period_id)
);
