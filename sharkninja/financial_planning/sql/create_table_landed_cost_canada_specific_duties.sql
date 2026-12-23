CREATE TABLE IF NOT EXISTS landed_cost_canada_specific_duties (
    product varchar,
    master_item varchar,
    category varchar,
    sub_category varchar,
    cdn_tariff_code varchar,
    origin_cn_hk_th_id varchar,
    origin_vn_my_kr varchar,
    origin_kh varchar,
    start_month varchar,
    start_year varchar,
    end_month varchar,
    end_year varchar,
    _row_number number NOT NULL,
    _loaded_at timestamp_tz NOT NULL,
    _file_name varchar(255) NOT NULL
);

COMMENT ON TABLE landed_cost_canada_specific_duties IS
'Canada duty rates for finished goods. Source: the SFTP workbook
Canada Specific Duties.xlsx. Each delivery adds a full copy of the sheet.
Use the rows with the latest _loaded_at.';

COMMENT ON COLUMN landed_cost_canada_specific_duties.product IS
'Product. The sheet gives it only on the first row of a group.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.master_item IS
'Master item (model) of the product.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.category IS
'Product category, for example Cooking Heated.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.sub_category IS
'Product sub-category, for example Air Fryer.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.cdn_tariff_code IS
'Canada tariff code. The sheet gives it only on the first row of a group.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.origin_cn_hk_th_id IS
'Duty rate for origin China, Hong Kong, Thailand or Indonesia, as text from the
sheet. A fraction, for example 0.09 is 9%.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.origin_vn_my_kr IS
'Duty rate for origin Vietnam, Malaysia or Korea, as text from the sheet. A
fraction.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.origin_kh IS
'Duty rate for origin Cambodia, as text from the sheet. A fraction.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.start_month IS
'First month (1 to 12) that the rate applies to.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.start_year IS
'First year that the rate applies to.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.end_month IS
'Last month (1 to 12) that the rate applies to.';
COMMENT ON COLUMN landed_cost_canada_specific_duties.end_year IS
'Last year that the rate applies to.';
COMMENT ON COLUMN landed_cost_canada_specific_duties._row_number IS
'Sheet row of the data row. The header is row 4. Unique in one _loaded_at.';
COMMENT ON COLUMN landed_cost_canada_specific_duties._loaded_at IS
'Time when the job loaded the row into Snowflake. All rows of one delivery
have the same value.';
COMMENT ON COLUMN landed_cost_canada_specific_duties._file_name IS
'Name of the delivered workbook file.';
