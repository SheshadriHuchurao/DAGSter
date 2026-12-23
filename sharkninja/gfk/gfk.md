# GfK

Dagster pipeline for ingesting GfK StarTrack Portal point-of-sale reports (weekly and monthly) into the `gfk` schema in Snowflake.

---

## Overview

This module pulls retail tracking reports from GfK's StarTrack Portal API and lands them in Snowflake via S3. Two cadences run side by side: a weekly pipeline that walks the portal's report descriptions and downloads the latest available period per region, and a monthly pipeline that materializes one asset chain per configured report. Both paths follow the same shape (API -> local conversion -> S3 -> Snowflake stage -> `COPY INTO`).

### Data Sources

| Pipeline | API Platform | Endpoint | Description |
|----------|-------------|----------|-------------|
| Weekly report descriptions | GfK StarTrack Portal | `GET /api/v1/Reports?publishedSinceDaysOffset=21&page={n}&pageSize=100` | Paginated list of favorited reports; used to discover the latest available week per region |
| Weekly document download | GfK StarTrack Portal | `GET /api/v1/Reports/{reportId}/{documentId}/file` | Streams the underlying Excel/CSV file for a specific weekly report document |
| Monthly report existence check | GfK StarTrack Portal | `GET /api/v1/Reports/{reportId}` | Confirms a monthly report is accessible before pulling data |
| Monthly report data | GfK StarTrack Portal | `GET /api/v1/Reports/{reportId}/file?stream=true` | Returns the monthly report contents as a tab-delimited CSV stream |

The base URL is `https://startrack.mi.gfk.com`. Authentication is by API key in the `x-api-key` header.

---

## Architecture

### Weekly

```
StarTrack Portal /Reports (paginated)
        |
        v
report_descriptions  (filter to favorited weekly reports; pick latest week per region)
        |
        v
documents_in_csv     (download each region's latest reports; check and convert each file to CSV per Brand/Item; skip a file that fails the checks)
        |
        v
documents_in_s3      (upload converted CSVs to S3 under <env>/Market_Data/GFK/weekly/<country>/)
        |
        +--> brand_table  (create stage gfk_weekly_stage, create brands_weekly_revised, COPY INTO *_BRAND.csv)
        |
        v
        item_table        (reuse gfk_weekly_stage, create items_weekly_revised, COPY INTO *_ITEM.csv; then fail the run if a file failed the checks)
```

`item_table` depends on `brand_table` because `brand_table` creates the shared weekly Snowflake stage; `item_table` then filters the same staged files by `_ITEM.csv` suffix during `COPY INTO`.

Per-country file handling lives in `assets/weekly.py`:

- DE / FR / GB downloads arrive as tab-delimited CSV files with the monthly headers.
- A file with an `Item` column goes to `<file>_ITEM.csv`. All other files go to `<file>_BRAND.csv`.
- The DE brand file and the DE SKU file have the same name. The asset converts and deletes each file before it downloads the next file.
- Older downloads were Excel workbooks. The asset reads their sheets by hard-coded sheet names per country.
- For a UK or DE Excel workbook, the asset gets the week from the file name (e.g. `W09 26`).
- The weekly file checks do not apply to Excel workbooks.
- Any other country whose `_<CC>_` token isn't in the country map is logged and skipped.

### Weekly file checks

The weekly `COPY INTO` matches columns by name. It loads NULL for a column that is not in the file, and it does not fail.

Thus each weekly CSV file goes through the [monthly checks](#schema-normalization-monthly), with these rules from `_constants.py`:

- `WEEKLY_CSV_RENAME_MAP` maps the GfK headers to the weekly table column names, for example `Period` to `week`. It does not map columns by position.
- `WEEKLY_CSV_CANONICAL_COLUMNS` gives the 16 columns of each output file. The output file has only these columns.
- `WEEKLY_REQUIRED_VALUE_COLUMNS` gives the columns that must not have a blank value.
- `WEEKLY_PERIOD_PATTERN` gives the format of a week, for example `W44 26`.

If a file fails the checks, `documents_in_csv` logs the region, the report ID and each problem.

It deletes the raw file and any output of that file, so that `documents_in_s3` does not upload them. Then it continues with the other files.

Each run stages its files in `tmp_gfk/s3/<run ID>`. Runs that overlap use separate local directories.

`documents_in_csv` passes this directory to later assets. Retries use the same files. A missing directory makes `documents_in_s3` fail.

If no file matches `*_BRAND.csv` or `*_ITEM.csv`, the asset does not run that `COPY INTO`.

After `item_table` loads the other files, it fails the run and lists each bad file.

These weekly table columns came only from the Excel workbooks. They are NULL for all CSV loads:

- `power_type_or_basket`
- `channel_or_price_band_or_shopping_mode`
- `analytical_perspective`

### Monthly (per-report chain)

For each entry in `MONTHLY_REPORT_LIST`, `monthly.build_monthly_assets_for_report` instantiates a distinct four-asset chain. The 10 reports therefore produce 40 monthly assets total, grouped under `gfk_monthly`:

```
StarTrack Portal /Reports/{reportId}
        |
        v
gfk_monthly_raw__<safe_name>            (GET /Reports/{reportId} to confirm accessibility, then stream tab-delimited CSV into a DataFrame)
        |
        v
gfk_monthly_transformed__<safe_name>    (match headers, repair blank headers, enforce canonical column order, check values)
        |
        v
gfk_monthly_s3_partition__<safe_name>   (gzip CSV, upload to S3 under gfk/<table>/<reportId>/<partition>)
        |
        v
gfk_monthly_snowflake_loaded__<safe_name> (COPY INTO brands_monthly_revised or items_monthly_revised)
```

Routing to the target table is driven by the report's `data_key`: `BRAND` maps to `brands_monthly_revised`, `ITEM` maps to `items_monthly_revised`. The S3 key includes the report ID so concurrent reports targeting the same table don't collide.

### Configured Monthly Reports

| Region | Data Key | Report Name | Report ID |
|--------|----------|-------------|-----------|
| DE | BRAND | DE Mth Brand SKA +FC | 5585610 |
| DE | BRAND | DE Mth SteamCleaner Brand SKA +FC | 5608910 |
| DE | ITEM | DE Mth SKU SKA +FC | 5585580 |
| DE | ITEM | DE Mth SteamCleaner SKU SKA +FC | 5608920 |
| FR | BRAND | FR Mth Brand SKA +FC | 5593380 |
| FR | ITEM | FR Mth SKU SKA +FC | 5593400 |
| GB | BRAND | GB Mth Brand SKA +FC | 5590690 |
| GB | ITEM | GB Mth SKU SKA +FC | 5590700 |
| Scandinavia | BRAND | Scandinavia Mth Brand SKA +FC | 5599450 |
| Scandinavia | ITEM | Scandinavia Mth SKU SKA +FC | 5599440 |

---

## Snowflake Tables

All tables live in the `gfk` schema.

| Table | Loaded By | Load Mode | Notes |
|-------|-----------|-----------|-------|
| `gfk.brands_weekly_revised` | `brand_table` (weekly) | `COPY INTO` from `gfk_weekly_stage`, filtered to `*_BRAND.csv` | Schema declared in `sql/create_table_brands_weekly_revised.sql`; `_loaded_at` populated via `ROW_TIMESTAMP = True` |
| `gfk.items_weekly_revised` | `item_table` (weekly) | `COPY INTO` from `gfk_weekly_stage`, filtered to `*_ITEM.csv` | Schema declared in `sql/create_table_items_weekly_revised.sql` |
| `gfk.brands_monthly_revised` | `gfk_monthly_snowflake_loaded__<safe_name>` (monthly, BRAND reports) | `COPY INTO` from per-table stage | Schema declared in `sql/create_table_brands_monthly_revised.sql`; includes `_loaded_at` and `_file_name` |
| `gfk.items_monthly_revised` | `gfk_monthly_snowflake_loaded__<safe_name>` (monthly, ITEM reports) | `COPY INTO` from per-table stage | Schema declared in `sql/create_table_items_monthly_revised.sql` |

Stage names:

- Weekly: a single shared stage `gfk_weekly_stage` created by `brand_table` and reused by `item_table`. Both COPY statements scope by filename suffix.
- Monthly: each monthly target table gets its own stage, derived from the table name by the monthly `_snowflake.MonthlyClient`.

---

## Jobs and Schedules

| Job | Selection | Schedule (UTC) | Cron | Notes |
|-----|-----------|---------------|------|-------|
| `gfk_weekly` | All weekly assets (`report_descriptions` -> `item_table`) | 01:00 daily | `0 1 * * *` | Each run picks whatever the latest available report period is per region |
| `gfk_monthly_de_mth_brand_ska_fc` | DE Brand SKA +FC asset chain (report 5585610) | 01:00 daily | `0 1 * * *` | Runs the last available monthly partition; re-running picks up late-published country/period data |
| `gfk_monthly_de_mth_steamcleaner_brand_ska_fc` | DE SteamCleaner Brand chain (report 5608910) | 01:00 daily | `0 1 * * *` | Same cadence as above |
| `gfk_monthly_de_mth_sku_ska_fc` | DE Item chain (report 5585580) | 01:00 daily | `0 1 * * *` | |
| `gfk_monthly_de_mth_steamcleaner_sku_ska_fc` | DE SteamCleaner Item chain (report 5608920) | 01:00 daily | `0 1 * * *` | |
| `gfk_monthly_fr_mth_brand_ska_fc` | FR Brand chain (report 5593380) | 01:00 daily | `0 1 * * *` | FR data is known to publish late within the month (e.g., February data lands mid-March) |
| `gfk_monthly_fr_mth_sku_ska_fc` | FR Item chain (report 5593400) | 01:00 daily | `0 1 * * *` | |
| `gfk_monthly_gb_mth_brand_ska_fc` | GB Brand chain (report 5590690) | 01:00 daily | `0 1 * * *` | |
| `gfk_monthly_gb_mth_sku_ska_fc` | GB Item chain (report 5590700) | 01:00 daily | `0 1 * * *` | |
| `gfk_monthly_scandinavia_mth_brand_ska_fc` | Scandinavia Brand chain (report 5599450) | 01:00 daily | `0 1 * * *` | |
| `gfk_monthly_scandinavia_mth_sku_ska_fc` | Scandinavia Item chain (report 5599440) | 01:00 daily | `0 1 * * *` | |

The schedule fires daily so randomly published country/period data is picked up by a later run within the same month. Each run materializes whichever monthly partition is currently the last available; it re-downloads the full report and overwrites the staged S3 partition.

### Partitions and Backfill

Monthly jobs use `MonthlyPartitionsDefinition(start_date=datetime(2025, 2, 1), timezone="UTC", end_offset=1)`. The `end_offset=1` allows the current month's partition to be materialized before the month closes (so a run on, say, May 6th can target the May partition). The weekly job is unpartitioned.

---

## Module Structure

```
sharkninja/gfk/
|-- __init__.py
|-- _constants.py            # Schema/group names, partition def, monthly report list, weekly stage name, rename maps, monthly and weekly file rules
|-- _file_checks.py          # Shared checks for monthly and weekly files: decoding, header matching, blank-header repair, schema and value checks
|-- _snowflake.py            # Snowflake Client (weekly) and MonthlyClient (monthly) for stage/COPY/table creation
|-- _startrack_portal.py     # StarTrack Portal HTTP resource (get, get_monthly_report_exists, get_monthly_report_data, extract_file_name)
|-- definitions.py           # Wires weekly + monthly assets, jobs, and schedules; builds per-report monthly jobs
|-- gfk.md
|-- assets/
|   |-- __init__.py
|   |-- _common.py           # Shared log_row_count helper
|   |-- monthly.py           # Monthly asset chain factory + transformation logic
|   |-- weekly.py            # Weekly asset chain + per-country Excel/CSV conversion
|-- resources/
|   |-- __init__.py
|   |-- _utils.py            # gfk_report resource (per-report config), gzip helper, report_id -> table_name map
|-- sql/
|   |-- copy_into_table.sql
|   |-- create_table_brands_monthly_revised.sql
|   |-- create_table_brands_weekly_revised.sql
|   |-- create_table_items_monthly_revised.sql
|   |-- create_table_items_weekly_revised.sql
```

---

## API Details

### Authentication

A single API key is sent on every request via the `x-api-key` header. `Accept-Language: en` and `accept: text/plain` are also set on the shared `requests.Session` at resource setup.

### Request Timeout

All StarTrack Portal HTTP calls use a 300-second timeout (set on the `requests.Session.get` call).

### Pagination (weekly report descriptions)

`report_descriptions` walks `GET /Reports?publishedSinceDaysOffset=21&page={n}&pageSize=100` incrementing `page` from 1 until either:

- the response body is an empty list, or
- the response returns HTTP 400 on a page > 1 (treated as end-of-pagination), or
- a non-200 status is returned on a page > 1 with no special handling (raises).

A non-200 on page 1 raises. Per-page results are filtered to entries where `isFavorite` is true and `periodName` matches the regex `^W(0[1-9]|[1-4][0-9]|5[0-3]) \d{2}$` (e.g., `W09 26`).

### Latest-week selection (weekly)

After all descriptions are collected, the weekly pipeline groups by `regionName` and picks the maximum `periodName` per region using a `(year_suffix, week_number)` sort key parsed from the label. Only the chosen week per region is downloaded.

### Document download (weekly)

`GET /Reports/{reportId}/{documentId}/file` is called with `stream=True`. The filename comes from the `Content-Disposition` response header; the country code is inferred from a `_<CC>_` token in the filename and looked up against the `_COUNTRY_SPECIFICS` map (DE, FR, GB). Files whose country can't be determined are logged and skipped.

### Monthly data fetch

Each monthly asset performs two requests per partition:

1. `GET /Reports/{reportId}` to confirm the report is accessible. A non-200 here raises with `Report {name} ({id}) not found or not accessible`.
2. `GET /Reports/{reportId}/file?stream=true` to retrieve the data. An empty DataFrame raises.

StarTrack does not declare a charset. `_file_checks.read_report` decodes the body as UTF-8 or, if that fails, as cp1252.

The files seen so far are cp1252, for example `ERIKSSØN`. The weekly CSV files use the same decoding.

The asset reads the body as a tab-delimited CSV. It reads all cells as text, so that the transform can find blank cells.

Both monthly calls are issued with `verify=False` (TLS verification disabled). The weekly `get` does not disable verification.

### Rate Limiting / Retries

There is no explicit retry, backoff, or rate-limit logic in this module. Exceptions from `requests` are logged and re-raised; the Dagster job machinery is responsible for any reruns.

### Schema normalization (monthly)

GfK can change the layout of a monthly file without notice. The transform accepts small changes that do not change the data.

It fails for all other changes, so that incorrect data does not go into Snowflake.

The checks are in `_file_checks.py`. The weekly CSV files use the same checks (see [Weekly file checks](#weekly-file-checks)).

The transform does these steps in this sequence:

1. **Header matching.** The transform matches the source headers to the keys of `MONTHLY_RENAME_MAPS[data_key]`.
   - First, it changes both to upper case, uses one space between words, and removes a dot at the end.
   - Thus `Brand`, `BRAND` and `SALES UNITS.` match without one alias for each.
2. **Empty columns at the end.** The transform removes blank-header columns at the row end that have no value in any row.
   - A GfK export can end each line with an extra tab, for example the Scandinavia brand file since Dec25.
   - An empty named column, or an empty blank-header column inside the row, stays. Then step 4 fails.
3. **Blank-header repair.** A GfK export can have blank headers in place of descriptive columns. Rows can move to the right.
   - Example: the GB brand file since May26 has no `Channel/Price Segment`, `BRAND` or `Period` header.
   - In the same file, the `VACUUM CLEANERS` rows move one cell to the right.
   - The values stay in sequence. The transform moves the values before the first numeric column into the missing columns.
   - The repair occurs only if each row has one value for each missing column, and the values are next to each other.
   - A value under a named header, for example `Country`, must go to that column.
   - If a row does not fit these rules, the transform fails and shows the first bad row.
   - The repair cannot put a value into a numeric column. The transform logs each repair at info level.
4. **Schema check.** The transform fails for missing canonical columns, blank headers, unexpected named columns and duplicate names.
5. **Column order.** The transform uses the order of `MONTHLY_CANONICAL_COLUMNS[data_key]`, because the monthly `COPY INTO` is positional.
6. **Value check.** The transform fails for these values:
   - A blank value in a column of `MONTHLY_REQUIRED_VALUE_COLUMNS`.
   - A period that does not match `MONTHLY_PERIOD_PATTERN`. A period has a month abbreviation and a year, for example `SEP 26`.
   - A value that is not a number in a column of `MONTHLY_NUMERIC_COLUMNS`.
   - `country` and the metric columns can be blank, because SKU files have blank values on `OTHERS` rows.

The error message for each failure gives the report name, the report ID and each problem that the transform found.

---

## Notes on what was not verified

- **Endpoint documentation links**: GfK's StarTrack Portal is an internal enterprise API; no public developer reference page exists to link to from the Data Sources table, so endpoint paths are shown as plain code.
- **TLS verification disabled on monthly calls** (`verify=False`): the code does not explain why this differs from the weekly path. Worth confirming with the original author whether this is intentional (e.g., a cert chain issue with the streaming endpoint) or a leftover from debugging.
- **Stage-naming convention for monthly tables**: monthly stages are created per target table by `MonthlyClient.create_stage`, but the actual stage name is constructed inside `sharkninja.common.snowflake.Client` (outside this module). The doc describes the behavior at this module's boundary.
- **Schedule rationale (days 1/6/11/16/21/26/30)**: the seven-fire cadence is described in the code comment as "late-published country/period data" insurance; the specific day-of-month picks aren't justified beyond "spread across the month."
