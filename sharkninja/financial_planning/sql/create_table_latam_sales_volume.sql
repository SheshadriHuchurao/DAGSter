CREATE TABLE IF NOT EXISTS latam_sales_volume (
    sku varchar2(30),
    mexico_tag varchar2(30),
    jan number(18, 6),
    feb number(18, 6),
    mar number(18, 6),
    apr number(18, 6),
    may number(18, 6),
    jun number(18, 6),
    jul number(18, 6),
    aug number(18, 6),
    sep number(18, 6),
    oct number(18, 6),
    nov number(18, 6),
    dec number(18, 6),
    full_year number(18, 6),
    month varchar2(30),
    year number(4),
    purpose varchar2(300),
    _loaded_at timestamp_tz NOT NULL,
    _file_name char(60) NOT NULL
);

COMMENT ON TABLE latam_sales_volume IS
'LATAM sales volume by SKU and month. Source: the SFTP workbooks
LATAM Sales Volume - <version>.xlsx. Each file is one forecast or budget
version. Use the rows with the latest _loaded_at for a version.';

COMMENT ON COLUMN latam_sales_volume.sku IS
'SKU.';
COMMENT ON COLUMN latam_sales_volume.mexico_tag IS
'Yes when the SKU is sold in Mexico, else No.';
COMMENT ON COLUMN latam_sales_volume.jan IS
'Sales volume (units) for January.';
COMMENT ON COLUMN latam_sales_volume.feb IS
'Sales volume (units) for February.';
COMMENT ON COLUMN latam_sales_volume.mar IS
'Sales volume (units) for March.';
COMMENT ON COLUMN latam_sales_volume.apr IS
'Sales volume (units) for April.';
COMMENT ON COLUMN latam_sales_volume.may IS
'Sales volume (units) for May.';
COMMENT ON COLUMN latam_sales_volume.jun IS
'Sales volume (units) for June.';
COMMENT ON COLUMN latam_sales_volume.jul IS
'Sales volume (units) for July.';
COMMENT ON COLUMN latam_sales_volume.aug IS
'Sales volume (units) for August.';
COMMENT ON COLUMN latam_sales_volume.sep IS
'Sales volume (units) for September.';
COMMENT ON COLUMN latam_sales_volume.oct IS
'Sales volume (units) for October.';
COMMENT ON COLUMN latam_sales_volume.nov IS
'Sales volume (units) for November.';
COMMENT ON COLUMN latam_sales_volume.dec IS
'Sales volume (units) for December.';
COMMENT ON COLUMN latam_sales_volume.full_year IS
'Sales volume (units) for the full year.';
COMMENT ON COLUMN latam_sales_volume.month IS
'Month of the forecast version, from the sheet. Blank for a budget.';
COMMENT ON COLUMN latam_sales_volume.year IS
'Year of the forecast or budget version, from the sheet.';
COMMENT ON COLUMN latam_sales_volume.purpose IS
'Version name from the sheet, for example Budget P3.';
COMMENT ON COLUMN latam_sales_volume._loaded_at IS
'Time when the job loaded the row into Snowflake. All rows of one file have
the same value.';
COMMENT ON COLUMN latam_sales_volume._file_name IS
'Name of the CSV file (.csv.gz) that the job made from the workbook.';
