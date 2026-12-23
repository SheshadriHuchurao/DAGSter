# DTC Pricing

Dagster pipelines that turn North America DTC pricing source files into Salesforce/SFCC price books and `DTC_PRICING` Snowflake tables.

---

## Overview

This module has two independent, sensor-driven pipelines:

- **Promo** reads a color-coded DTC promo calendar workbook from SharePoint, derives contiguous price spans per site SKU, writes per-brand CSV price books back to SharePoint, builds a Demandware (SFCC) price book XML and uploads it to the DTC SFTP server, and appends a color-aware copy of the spans into Snowflake.
- **SR and employee** reads a North America price book CSV from S3, reshapes the wide suggested-retail and employee-price columns into long form (one row per site SKU and country), and appends the result into Snowflake.

### Data Sources

| Pipeline | Source | Path | Description |
|----------|--------|------|-------------|
| Promo | SharePoint site `NorthAmericaGlobalDigitalStrategy`, folder `Assortment and Promo` | `CY<year>-DTC-Promo-Calendar.xlsm` | Color-coded promo calendar workbook (per-brand `<Brand> <year> NPs` sheets); `<year>` is taken from the `year` value in the trigger file |
| SR and employee | S3 | `s3://sn-snowflake/Pricebooks/NA_Pricebooks.csv` | Wide CSV of suggested-retail and employee prices for US, CA, and MX |

### Source File Cadence

Both pipelines are event-driven rather than tied to a fixed publish rhythm, so no day-of-week cadence is documented here:

- The promo pipeline runs only when a human (or upstream process) drops a `generate_price_spans.yml` trigger file into the SharePoint `Assortment and Promo` folder. The file is a small YAML document carrying the `year` to process and a `destinations` list selecting where the price spans go (any of `share_point`, `snowflake`); for example `year: 2026` with `destinations: [share_point, snowflake]`. The sensor parses it, passes both values to the pipeline as run config, and then consumes (deletes) the trigger file before requesting the run.
- The SR-and-employee pipeline runs whenever the S3 object `s3://sn-snowflake/Pricebooks/NA_Pricebooks.csv` changes; the sensor keys each run on the object's `LastModified` timestamp, so an unchanged file does not retrigger.

---

## Architecture

Two asset chains, one per pipeline.

Promo (fans out from the in-memory data frames into a SharePoint/SFTP branch and a Snowflake branch; each branch is gated by the trigger file's `destinations` list):

```
SharePoint .xlsm
      |
      v
dtc_pricing_promo_data_frames          (download workbook; color-aware extract per brand)
      |
      |-- dtc_pricing_promo_share_point (per-brand CSV price spans uploaded to SharePoint; runs only if `share_point` in destinations)
      |        |
      |        v
      |   price_books_local             (build Demandware price book XML)
      |        |
      |        v
      |   price_books_sftp              (upload XML to DTC SFTP server)
      |
      |-- dtc_pricing_promo_gzipped     (color-aware spans -> gzipped CSV; runs only if `snowflake` in destinations)
               |
               v
          dtc_pricing_promo_in_s3_bucket (upload to S3)
               |
               v
          dtc_pricing_promo_snowflake_table (COPY INTO DTC_PRICING.PROMO)
```

SR and employee:

```
S3 NA_Pricebooks.csv
      |
      v
dtc_pricing_sr_and_employee_local        (download raw CSV from S3)
      |
      v
dtc_pricing_sr_and_employee_gzipped      (melt SRP/EMP columns to long form; gzip)
      |
      v
dtc_pricing_sr_and_employee_in_s3_bucket (upload to S3)
      |
      v
dtc_pricing_sr_and_employee_snowflake_table (COPY INTO DTC_PRICING.SR_AND_EMPLOYEE)
```

Notes on the promo extract:

- Each brand sheet (`Shark <year> NPs`, `Ninja <year> NPs`) is parsed cell by cell; the year is the configured `year` from the trigger file, and date columns are those whose header begins with that year. The net price and the cell's fill color are captured for every (site SKU, date) cell.
- Spans are built by grouping on site SKU, sorting by date, and merging consecutive days that share the same price (and, for the Snowflake copy, the same color).
- Blue and purple cells are excluded from the SharePoint CSV price books, but the Snowflake copy keeps every span and records the cell color (RGB, theme, tint, and an "is blue" flag).
- Duplicate site SKUs raise `DuplicateSiteSKUError`; when that happens the run writes an error file to SharePoint and skips both the SFTP price book and the Snowflake load (the `output_required=False` assets yield nothing).
- The `destinations` list in the trigger file decides which branches actually emit output. `dtc_pricing_promo_share_point` returns early (yielding nothing) when `share_point` is absent, which also short-circuits the downstream `price_books_local`/`price_books_sftp` SFTP upload; `dtc_pricing_promo_gzipped` returns early when `snowflake` is absent, short-circuiting the S3 upload and Snowflake load. Both are `output_required=False`, so a skipped branch simply produces no downstream runs.

---

## Snowflake Tables

Both tables live in the `DTC_PRICING` schema and are append-only; every row is stamped with `_loaded_at` at copy time, which is part of the primary key.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `DTC_PRICING.PROMO` | Color-aware promo price spans per site SKU and country | Append |
| `DTC_PRICING.SR_AND_EMPLOYEE` | Suggested-retail and employee prices per site SKU and country | Append |

`DTC_PRICING.PROMO` columns: `SKU`, `SITE_SKU`, `COUNTRY`, `CURRENCY_CODE`, `ONLINE_FROM`, `ONLINE_TO`, `NET_PRICE`, `EXCEL_CELL_COLOR_IS_BLUE`, `EXCEL_CELL_COLOR_TYPE`, `EXCEL_CELL_COLOR_RGB`, `EXCEL_CELL_COLOR_THEME`, `EXCEL_CELL_COLOR_TINT`, `_LOADED_AT`. Primary key: `(SITE_SKU, COUNTRY, ONLINE_FROM, _LOADED_AT)`.

`DTC_PRICING.SR_AND_EMPLOYEE` columns: `SITE_SKU`, `COUNTRY`, `CURRENCY_CODE`, `SUGGESTED_RETAIL_PRICE`, `EMPLOYEE_SALE_PRICE`, `_LOADED_AT`. Primary key: `(SITE_SKU, COUNTRY, _LOADED_AT)`.

---

## Jobs and Sensors

This module is triggered by sensors, not schedules. Each job is wired to one sensor.

| Job | Sensor | Trigger | Min interval | Notes |
|-----|--------|---------|--------------|-------|
| `dtc_pricing_promo` | `dtc_pricing_promo` | A `generate_price_spans.yml` file is present in the SharePoint `Assortment and Promo` folder | 120s | The sensor parses the YAML for its `year` and `destinations` values and applies them as run config to `dtc_pricing_promo_data_frames`, `dtc_pricing_promo_share_point`, and `dtc_pricing_promo_gzipped`, then deletes the trigger file before requesting a run, so each dropped trigger fires exactly one run |
| `dtc_pricing_sr_and_employee` | `dtc_pricing_sr_and_employee` | The S3 object `Pricebooks/NA_Pricebooks.csv` changes | 15 min | Run key is the object's `LastModified`; the source file is expected to change at most once per day |

---

## Module Structure

```
sharkninja/dtc_pricing/
|-- __init__.py
|-- _color.py             # RGB/blue/purple color classification for promo cells
|-- _config.py            # PromoConfig, Destination enum, YAML trigger-file parser, and run-config builder
|-- _constants.py         # Domain name, SharePoint site/folder, S3 bucket and key
|-- _geography.py         # Country definitions (code, currency, time zone, workbook name template)
|-- _price_books.py       # Builds the Demandware (SFCC) price book XML
|-- definitions.py        # Wires assets, jobs, resources, and the two sensors
|-- dtc_pricing.md
|-- assets/
|   |-- __init__.py
|   |-- _common.py        # Shared S3 -> Snowflake COPY INTO helper
|   |-- _extraction.py     # Excel worksheet extraction (Extractor, color/price parsing, DuplicateSiteSKUError)
|   |-- promo.py          # Promo price-span build, SFTP/Snowflake load
|   |-- sr_and_employee.py # SR/employee melt-and-load pipeline
|-- sql/
|   |-- create_table_promo.sql
|   |-- create_table_sr_and_employee.sql
```
