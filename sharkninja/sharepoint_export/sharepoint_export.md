# SharePoint Export

Dagster pipeline that exports FP&A Excel workbooks from Snowflake to SharePoint: a monthly "Forecast Monthly Consensus Snap" snapshot and a "live" forecast.

---

## Overview

This module builds multi-tab Excel workbooks (`.xlsx`) from views in the `FINANCIAL_PLANNING_SHARE` schema and uploads them to the GlobalDataExports SharePoint site. There are two independent exports:

| Export | Asset | Workbook | SharePoint folder | Trigger |
|--------|-------|----------|-------------------|---------|
| Consensus snapshot | `consensus_snapshot_export` | `Forecast Monthly Consensus Snap.xlsx` | `Sales/ConsensusSnapshot` | Sensor, every 4 hours |
| Live forecast | `live_forecast_export` | `Forecast Monthly.xlsx` | `Sales` | Schedule, every hour (UTC); 6 fixed tabs plus one POS Weekly tab per fiscal year in the configured range (tab count varies with the range and with any row-limit splits) |

For the consensus snapshot, a sensor polls Snowflake every four hours for a new consensus period; when one is detected the export runs automatically. The consensus period can also be overridden manually by setting both `consensus_year` and `consensus_month` in the asset config.

### Data Sources

Consensus snapshot (`consensus_snapshot_export`):

| Tab | Snowflake View | Filter |
|-----|---------------|--------|
| GMRU Export | `FINANCIAL_PLANNING_SHARE.CONSENSUS_GMRU_EXPORT` | `CONSENSUS_YEAR` and `CONSENSUS_MONTH` |
| NA Ship Export | `FINANCIAL_PLANNING_SHARE.CONSENSUS_NA_SHIP_EXPORT` | `CONSENSUS_YEAR` and `CONSENSUS_MONTH` |
| POS Export | `FINANCIAL_PLANNING_SHARE.CONSENSUS_POS_EXPORT` | `CONSENSUS_YEAR` and `CONSENSUS_MONTH` |
| OH Export | `FINANCIAL_PLANNING_SHARE.CONSENSUS_OH_EXPORT` | `CONSENSUS_YEAR` and `CONSENSUS_MONTH` |
| SC Export | `FINANCIAL_PLANNING_SHARE.CONSENSUS_SC_EXPORT` | `Fiscal Year` between consensus year and consensus year + 1 |
| Events Export | `FINANCIAL_PLANNING_SHARE.CONSENSUS_EVENT_EXPORT` | Latest `consensus_date` |

Live forecast (`live_forecast_export`):

| Tab | Snowflake View | Filter |
|-----|---------------|--------|
| GMRU Export | `FINANCIAL_PLANNING_SHARE.LIVE_GMRU_EXPORT` | `FISCAL_YEAR` between `_YEAR_FROM` (2025) and `_YEAR_TO` (2027) |
| NA Ship Export | `FINANCIAL_PLANNING_SHARE.LIVE_NA_SHIP_EXPORT` | `FISCAL_YEAR` between `_YEAR_FROM` and `_YEAR_TO`; pivoted so each fiscal year in the range gets its own set of shipment-amount/units columns |
| POS Export | `FINANCIAL_PLANNING_SHARE.LIVE_POS_EXPORT` | `FISCAL_YEAR` between `_YEAR_FROM` and `_YEAR_TO` |
| OH Export | `FINANCIAL_PLANNING_SHARE.LIVE_ON_HAND_EXPORT` | `FISCAL_YEAR` between `_YEAR_FROM` and `_YEAR_TO`; pivoted so each fiscal year gets its own retail-inventory column |
| SC Export | `FINANCIAL_PLANNING_SHARE.LIVE_SC_EXPORT` | `FISCAL_YEAR` between `_YEAR_FROM` and `_YEAR_TO` |
| Events Export | `FINANCIAL_PLANNING_SHARE.LIVE_EVENT_EXPORT` | `YEAR(event_start_date)` between `_YEAR_FROM` and `_YEAR_TO` |
| POS `<year>` Weekly Export (one tab per fiscal year from `_YEAR_FROM` to `_YEAR_TO`, e.g. `POS 2025 Weekly Export`, `POS 2026 Weekly Export`, `POS 2027 Weekly Export`) | `FINANCIAL_PLANNING_SHARE.LIVE_POS_WEEKLY_EXPORT` | `FISCAL_YEAR = <year>` |

If any tab's result set exceeds the Excel worksheet row limit (1,048,576 rows), the export automatically continues writing into an additional, numbered worksheet (e.g. `GMRU Export`, `GMRU Export 2`) rather than truncating the data. A worksheet is split just before it would exceed the limit, so the split point falls a batch (100,000 rows) short of the hard limit rather than exactly at it.

Consensus period detection queries `dim.sales_forecast_history` (in the `PROD` Snowflake database) for the maximum `parent_consensus_date` where `consensus_type_id = 1`, taking its year and month. All view queries and the period-detection query are qualified against the `PROD` database.

---

## Architecture

The module exposes two assets, each materialized by its own job. Neither has upstream asset dependencies; their inputs are the module's own SharePoint resource, the shared `snowflake` resource (defined outside this module), and — for the consensus snapshot — optional config.

~~~mermaid
flowchart LR
    subgraph Trigger
        sensor["sharepoint_export_consensus_snapshot_sensor"]
        schedule["sharepoint_export_live schedule (0 * * * *)"]
    end
    subgraph Runs
        job1["job: sharepoint_export_consensus_snapshot"]
        asset1["asset: consensus_snapshot_export"]
        job2["job: sharepoint_export_live"]
        asset2["asset: live_forecast_export"]
    end
    sensor -->|"RunRequest (consensus_year, consensus_month)"| job1
    job1 -->|materialize| asset1
    schedule --> job2
    job2 -->|materialize| asset2
~~~

Both assets follow the same shape, built from the helpers in `assets/_common.py`: load each tab's SQL with parameters substituted (`load_query`), then hand the query to a shared `WorkbookBuilder` that streams the results into one or more write-only worksheets (`write_query_sheets`), save the workbook under `tmp_sharepoint_export/`, and upload it (`upload_to_sharepoint`). Each asset keeps only its own tab list, SQL parameters, workbook filename, and target folder.

Both workbooks are opened by `WorkbookBuilder` via `openpyxl.Workbook(write_only=True)`. `write_query_sheets` executes the query, fetches rows from the cursor in batches of 100,000 (`cursor.fetchmany`), and appends each batch directly to the worksheet as it arrives, so the full result set is never held in memory as a `DataFrame` or as retained `Cell` objects. Column widths are set up-front from the cursor's column names, and the Excel Table (`TableStyleMedium2`) is added once the row count for that worksheet is known. If a tab's rows would push a worksheet past Excel's 1,048,576-row limit, `write_query_sheets` closes out the current worksheet's table and opens a new, numbered worksheet (`<tab> 2`, `<tab> 3`, ...) to continue writing, so large result sets span multiple tabs instead of being truncated or failing.

### Consensus snapshot

Within a single run the asset determines the consensus period from run config (when both `consensus_year` and `consensus_month` are provided) or (if omitted) by executing `detect_consensus_period.sql`, then queries each of the six views, writes one worksheet per view, saves the workbook locally, and uploads it to SharePoint:

~~~mermaid
flowchart TD
    period["consensus_year/month (run config or detect_consensus_period.sql)"]
    subgraph Snowflake["Snowflake FINANCIAL_PLANNING_SHARE"]
        gmru["CONSENSUS_GMRU_EXPORT"]
        na["CONSENSUS_NA_SHIP_EXPORT"]
        pos["CONSENSUS_POS_EXPORT"]
        oh["CONSENSUS_OH_EXPORT"]
        sc["CONSENSUS_SC_EXPORT"]
        events["CONSENSUS_EVENT_EXPORT"]
    end
    subgraph Workbook["Excel workbook (.xlsx)"]
        wb["6 worksheets, one Excel Table each"]
    end
    local["Local file (tmp_sharepoint_export/)"]
    sp["SharePoint: Sales/ConsensusSnapshot"]

    period --> gmru & na & pos & oh & sc
    latest["MAX(consensus_date) — always latest"] --> events
    gmru & na & pos & oh & sc & events --> wb
    wb --> local
    local -->|upload_file| sp
~~~

> [!NOTE]
> Not every worksheet honors a manual period override. The GMRU, NA-ship, POS, and OH exports filter on both `consensus_year` and `consensus_month`; the SC export filters on `consensus_year` only (fiscal year and the year after), ignoring the month. The **Events** export (`consensus_event_export_sql.sql`) ignores the configured period entirely and always returns the rows for `MAX(consensus_date)`. So a run for an older consensus period will still export the latest Events tab — operators should not expect all six worksheets to reflect the override.

Each worksheet includes a header block (consensus year/month in rows 1-2), then an Excel Table starting at row 4 with `TableStyleMedium2` striped formatting.

### Live forecast

The live forecast export has no period detection: it queries a fixed fiscal-year window (`_YEAR_FROM` through `_YEAR_TO`, currently 2025-2027) and uploads the workbook to the `Sales` folder, alongside (not inside) the `ConsensusSnapshot` folder used by the snapshot export. Six tabs (GMRU, NA Ship, POS, OH, SC, and Events - see `_FIXED_TABS`) are always present; one additional "POS `<year>` Weekly Export" tab is generated per fiscal year in `_YEARS` (`_YEAR_FROM` through `_YEAR_TO` inclusive). The total tab count therefore depends on the configured year range, and can grow further if any single tab's row count forces a split into numbered continuation worksheets.

~~~mermaid
flowchart TD
    years["fiscal_year BETWEEN _YEAR_FROM (2025) AND _YEAR_TO (2027)"]
    subgraph Snowflake["Snowflake FINANCIAL_PLANNING_SHARE"]
        lgmru["LIVE_GMRU_EXPORT"]
        lna["LIVE_NA_SHIP_EXPORT (pivoted per fiscal year)"]
        lpos["LIVE_POS_EXPORT"]
        loh["LIVE_ON_HAND_EXPORT (pivoted per fiscal year)"]
        lsc["LIVE_SC_EXPORT"]
        lev["LIVE_EVENT_EXPORT"]
        lposw["LIVE_POS_WEEKLY_EXPORT (one query per fiscal year)"]
    end
    subgraph Workbook["Forecast Monthly.xlsx"]
        wb2["6 fixed tabs + 1 POS Weekly tab per fiscal year, one or more Excel Tables each"]
    end
    local2["Local file (tmp_sharepoint_export/)"]
    sp2["SharePoint: Sales (Forecast Monthly.xlsx)"]

    years --> lgmru & lna & lpos & loh & lsc & lev & lposw
    lgmru & lna & lpos & loh & lsc & lev & lposw --> wb2
    wb2 --> local2
    local2 -->|"resumable_upload (56 MiB chunks)"| sp2
~~~

Most live tabs sort their rows before streaming to the worksheet; the events tab (`live_event_export.sql`) keeps whatever order Snowflake returns:

| Tab | ORDER BY |
|-----|----------|
| GMRU Export | `customer, region, warehouse, item, nickname, forecast_status, fiscal_year`, then `fiscal_month` numerically (`fiscal_month_name = 'Total'` sorts last) |
| NA Ship Export | `customer, region, item, fiscal_quarter`, then `fiscal_month` in calendar order Jan-Dec, `'Total'` last, anything else after that |
| OH Export | Same as NA Ship Export |
| POS Export | `region, customer, item, nickname, forecast_status, fiscal_year`, then `fiscal_month` numerically (`'Total'` sorts last) |
| POS `<year>` Weekly Export | `region, customer, item, nickname, forecast_status, fiscal_year, fiscal_week` |
| SC Export | `nickname, region, category, item, forecast_status, fiscal_year` |

The NA Ship and OH tabs pivot their underlying view by fiscal year: a `year_pivot` CTE aggregates one shipment-amount/units column pair (NA Ship) or one retail-inventory column (OH) per fiscal year in `_YEARS`, filters out rows where every one of those pivoted columns is zero (`HAVING <year>-conditions OR'd together`), and the final `SELECT` aliases each pivoted column per year (e.g. `"2025 Proposed Shipment $"`, `"2026 Retail Inventory with Proposed"`).

> [!NOTE]
> `_YEAR_FROM` and `_YEAR_TO` in `assets/live.py` are hard-coded string literals, not derived from the run date or run config. `_YEARS` (and therefore the number of POS Weekly tabs and pivoted year-columns) is derived from that same range, so extending the export to a new fiscal year still requires a code change to `_YEAR_FROM`/`_YEAR_TO`.

The worksheet header block holds `Year From` / `Year To` in rows 1-2, with the Excel Table starting at row 4 — the same layout as the snapshot workbook.

---

## Jobs, Sensors, and Schedules

| Job | Trigger | Schedule (UTC) | Cron | Notes |
|-----|---------|----------------|------|-------|
| `sharepoint_export_consensus_snapshot` | Sensor (`sharepoint_export_consensus_snapshot_sensor`) | — | — | Fires when a new consensus period appears in Snowflake |
| `sharepoint_export_live` | Schedule (`sharepoint_export_live`) | Every hour | `0 * * * *` | Runs hourly; uploads the workbook |

The sensor (`sharepoint_export_consensus_snapshot_sensor`) uses cursor-based deduplication: it stores the last-seen period as `"YYYY-MM"` and only emits a `RunRequest` when the detected period differs from the cursor. The emitted `RunRequest` passes the detected `consensus_year` and `consensus_month` into the asset's op config.

The live job runs on the `sharepoint_export_live` schedule (`0 * * * *`), refreshing the workbook once per hour.

---

## Module Structure

```
sharkninja/sharepoint_export/
|-- __init__.py
|-- _constants.py          # Domain name, SharePoint site/folders, sensor interval
|-- definitions.py         # Wires assets, jobs, sensor, and resources
|-- sensors.py             # Consensus period sensor (polls every 4 hours)
|-- sharepoint_export.md
|-- assets/
|   |-- __init__.py
|   |-- _common.py              # TabSpec plus shared query/worksheet/upload helpers
|   |-- consensus_snapshot.py   # Consensus snapshot export asset
|   |-- live.py                 # Live forecast export asset
|-- sql/
|   |-- detect_consensus_period.sql     # Finds latest consensus year/month
|   |-- consensus_gmru_export_sql.sql
|   |-- consensus_na_ship_export_sql.sql
|   |-- consensus_pos_export_sql.sql
|   |-- consensus_oh_export_sql.sql
|   |-- consensus_sc_export_sql.sql
|   |-- consensus_event_export_sql.sql
|   |-- live_gmru_export.sql            # Live forecast GMRU tab
|   |-- live_na_ship_export.sql        # Live forecast NA Ship tab (year-pivoted)
|   |-- live_pos_export.sql            # Live forecast POS monthly tab
|   |-- live_oh_export.sql             # Live forecast On-Hand tab (year-pivoted)
|   |-- live_sc_export.sql             # Live forecast SC tab
|   |-- live_event_export.sql          # Live forecast Events tab
|   |-- live_pos_weekly_export.sql     # Live forecast POS Weekly tab, one query per fiscal year
```

### Shared helpers (`assets/_common.py`)

| Helper | Purpose |
|--------|---------|
| `TabSpec` | Frozen dataclass pairing a worksheet name with its SQL file; optionally carries `name_templates`/`expression_templates`/`alias_templates` for tabs whose query pivots a value per fiscal year (validated in `__post_init__` so the three tuples are all-or-nothing and consistently sized) |
| `load_query` | Reads a tab's SQL file and substitutes `{...}` parameters |
| `WorkbookBuilder` | Opens a write-only `openpyxl.Workbook` and exposes `write_query_sheets`, which runs a query on the `snowflake` resource and streams results into one or more write-only worksheets: column widths are configured up-front, then the builder's top rows, a blank row, and wrapped-text column headers are appended, followed by result rows fetched from the cursor in batches of 100,000; if a worksheet would exceed Excel's 1,048,576-row limit, the current worksheet's `TableStyleMedium2` Excel Table is finalized and a new, numbered worksheet (`<tab> 2`, `<tab> 3`, ...) is opened to continue streaming |
| `upload_to_sharepoint` | Uploads a local file to a site/folder using `resumable_upload` in 56.25 MiB chunks (a multiple of the 320 KiB Graph API requirement), logging before and after |

`_constants.py` splits the SharePoint destination into `SALES_FOLDER` (`Sales`, the live forecast target) and `CONSENSUS_FOLDER` (`Sales/ConsensusSnapshot`, the snapshot target); the old single `FOLDER_PATH` constant is gone.
