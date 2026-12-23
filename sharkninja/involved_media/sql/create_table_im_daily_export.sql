CREATE OR REPLACE TABLE im_daily_export (
    airing_id VARCHAR,
    week VARCHAR,
    date_aired VARCHAR,
    time_aired VARCHAR,
    station_call_letters VARCHAR,
    display_spot_name VARCHAR,
    length VARCHAR,
    phone_number_aired VARCHAR,
    creative_aired VARCHAR,
    spend VARCHAR,
    brand VARCHAR,
    campaign VARCHAR,
    cash_pi VARCHAR,
    commission VARCHAR,
    _loaded_at TIMESTAMP_TZ NOT NULL,
    _file_name VARCHAR NOT NULL
);
