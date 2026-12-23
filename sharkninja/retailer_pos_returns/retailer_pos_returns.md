# Retailer POS Returns

Dagster pipeline for ingesting retailer point-of-sale returns data from an SFTP server into the `RETAILER_POS_RETURNS` schema in Snowflake.

The Dagster definitions register eight sensor-driven jobs.

---

## Overview

This module loads retailer files from an SFTP server into per-retailer Snowflake tables.

Eight jobs read their own SFTP folders. A daily sensor starts each job:

- `retailer_pos_returns_costco_us`
- `retailer_pos_returns_costco_ca`
- `retailer_pos_returns_walmart_us`
- `retailer_pos_returns_walmart_canada`
- `retailer_pos_returns_home_depot`
- `retailer_pos_returns_target`
- `retailer_pos_returns_sams_club`
- `retailer_pos_returns_ctc`

Each Costco job produces two related tables for its country. See Costco Jobs below.

The Walmart US job produces one table. See Walmart US Job below.

The Walmart Canada job produces one table. See Walmart Canada Job below.

The Home Depot job produces one table. See Home Depot Job below.

The Target job produces one table. See Target Job below.

The Sam's Club job produces one table. See Sam's Club Job below.

The CTC job produces one table. See CTC Job below.

### Data Sources

| Pipeline | Partition Key | Source | SFTP Path | Description |
|----------|----------------|--------|-----------|-------------|
| Costco Canada | File name (Costco job only) | SFTP | `/retailer_pos_returns/rawdata/Costco CA` | POS returns for Costco Canada stores |
| Costco US | File name (Costco job only) | SFTP | `/retailer_pos_returns/rawdata/Costco US` | POS returns for Costco US stores |
| Walmart US | File name (Walmart US job only) | SFTP | `/retailer_pos_returns/rawdata/Walmart US` | POS returns for Walmart US stores |
| Walmart Canada | File name (Walmart Canada job only) | SFTP | `/retailer_pos_returns/rawdata/Walmart Canada` | POS returns for Walmart Canada stores |
| Home Depot | File name (Home Depot job only) | SFTP | `/retailer_pos_returns/rawdata/Home Depot` | POS returns for Home Depot stores |
| Target | File name (Target job only) | SFTP | `/retailer_pos_returns/rawdata/Target Data` | POS returns for Target stores |
| Sam's Club | File name (Sam's Club job only) | SFTP | `/retailer_pos_returns/rawdata/Sam's Club` | POS returns for Sam's Club stores |
| CTC | File name (CTC job only) | SFTP | `/retailer_pos_returns/rawdata/CTC` | POS returns for CTC stores |

All eight jobs partition by file name.

### Source File Cadence

- The eight file-name sensors check their SFTP folders once per day.
- The upstream retailer file-drop cadence has not been verified from Snowflake load history.

---

## Architecture

### Costco Jobs

Each job reads the `Costco US` or `Costco CA` SFTP folder. Each job splits every file into deduction notice headers and their line items.

The `retailer_pos_returns_costco_us_sensor` and `retailer_pos_returns_costco_ca_sensor` sensors start the jobs.

Each sensor lists its folder once per day.

Each job has one asset: `costco_us_snowflake` or `costco_ca_snowflake`. The asset does all steps in one run.

The diagram shows the US job. The CA job has the same steps with `ca` in each name.

```mermaid
flowchart LR
    CUS_SENSOR["retailer_pos_returns_costco_us_sensor<br/>daily scan"] --> CUS_ASSET
    subgraph Asset["costco_us_snowflake (one asset, one run)"]
        CUS_ASSET["download file from SFTP"] --> CUS_PARSE["parse into notice and item CSV streams"]
        CUS_PARSE --> CUS_NOTICES["upload notices to S3<br/>COPY into notices table"]
        CUS_NOTICES --> CUS_ITEMS["upload items to S3<br/>COPY into items table"]
    end
    CUS_ITEMS --> SF[("COSTCO_US_DEDUCTION_NOTICES<br/>COSTCO_US_ITEMS")]
    CCA["costco_ca_snowflake<br/>same steps, started by<br/>retailer_pos_returns_costco_ca_sensor"] --> SFCA[("COSTCO_CA_DEDUCTION_NOTICES<br/>COSTCO_CA_ITEMS")]
```

The `costco.py` module holds the shared Costco code. It defines `Config`, `pipe` and the file parser.

`Config` subclasses `_common.Config` in the package root. It takes a country code.

It sets the SFTP folder name, the data set names and the dynamic partitions definition.

`costco_us.py` creates `Config("us")`. `costco_ca.py` creates `Config("ca")`. Both call `pipe`.

The sensors call `_detect_files` in `definitions.py`. The Walmart US sensor uses the same function.

- The parser accepts `.csv` files and the first sheet of an `.xlsx` file.
- It reads a notice header as `Label:` and value pairs, then skips to the `Units Received` row and reads the item rows.
- The asset is partitioned by file name, not by retailer.
- Each item row stores `notice_start_row_number`. This is the row where its notice begins in the file.
- The asset loads the notices table first and the items table second, because the items table has a foreign key to the notices table.
- The sensor adds every listed file name as a partition key. It requests one run for each name.
- The run key is the file name, so Dagster does not request the same file name twice.
- The sensor does not filter the listing. It does not check the file name pattern or modification time.

### Walmart US Job

The `retailer_pos_returns_walmart_us` job has one asset: `walmart_us_snowflake`. The asset does all steps in one run.

The `retailer_pos_returns_walmart_us_sensor` sensor starts the job. It lists the `Walmart US` folder once per day.

```mermaid
flowchart LR
    WSENSOR["retailer_pos_returns_walmart_us_sensor<br/>daily scan"] --> WASSET
    subgraph WAsset["walmart_us_snowflake (one asset, one run)"]
        WASSET["download file from SFTP"] --> WREAD["read Sheet1 with pandas<br/>add _file_name and _source_row_number"]
        WREAD --> WGZ["write CSV and gzip it"]
        WGZ --> WS3["upload to S3<br/>COPY into table"]
    end
    WS3 --> WSF[("WALMART_US")]
```

- The asset uses file-name partitions in a `DynamicPartitionsDefinition` named `retailer_pos_returns_walmart_us`.
- `SingleDataSetConfig` in `assets/_common.py` builds that definition.
- It derives the data set name `walmart_us` from the folder name.
- The asset reads the sheet named `Sheet1`. The run fails if the file has no such sheet.
- `_source_row_number` is the Excel row number of each data row. The first data row is row 2.
- The table has an explicit schema from `create_table_walmart_us.sql`, not an inferred one.
- The sensor adds every listed file name as a partition key.
- The sensor requests one run for each name. The run key is the file name.
- The sensor does not filter the listing, as for Costco.

### Walmart Canada Job

The `retailer_pos_returns_walmart_canada` job has one asset: `walmart_canada_snowflake`. The asset does all steps in one run.

The `retailer_pos_returns_walmart_canada_sensor` sensor starts the job. It lists the `Walmart Canada` folder once per day.

```mermaid
flowchart LR
    WCSENSOR["retailer_pos_returns_walmart_canada_sensor<br/>daily scan"] --> WCASSET
    subgraph WCAsset["walmart_canada_snowflake (one asset, one run)"]
        WCASSET["download file from SFTP"] --> WCREAD["read first sheet with pandas<br/>add _source_row_number"]
        WCREAD --> WCCLEAN["rename columns"]
        WCCLEAN --> WCS3["upload CSV to S3<br/>COPY into table"]
    end
    WCS3 --> WCSF[("WALMART_CANADA")]
```

- The asset uses file-name partitions in a `DynamicPartitionsDefinition` named `retailer_pos_returns_walmart_canada`.
- `SingleDataSetConfig` in `assets/_common.py` builds that definition. It derives the data set name `walmart_canada`.
- The asset scans the first sheet's first 100 rows for a header containing `WM Week` and `Vendor Stk Nbr`.
- `_source_row_number` is the Excel row number of each data row. The first data row follows the detected header.
- A function renames each column. It trims spaces, replaces spaces with underscores, and lowers the case.
- The table has an explicit schema from `create_table_walmart_canada.sql`, not an inferred one.
- The asset calls `copy_data_frame_to_snowflake` in `assets/_common.py`. The Walmart US asset calls it too.
- The sensor adds every listed file name as a partition key. It requests one run for each name.
- The run key is the file name. The sensor does not filter the listing, as for Costco.

### Home Depot Job

The `retailer_pos_returns_home_depot` job has one asset: `home_depot_snowflake`. The asset does all steps in one run.

The `retailer_pos_returns_home_depot_sensor` sensor starts the job. It lists the `Home Depot` folder once per day.

```mermaid
flowchart LR
    HSENSOR["retailer_pos_returns_home_depot_sensor<br/>daily scan"] --> HASSET
    subgraph HAsset["home_depot_snowflake (one asset, one run)"]
        HASSET["download file from SFTP"] --> HREAD["read Sheet1 with pandas<br/>add _source_row_number"]
        HREAD --> HCLEAN["rename columns<br/>drop total and blank rows"]
        HCLEAN --> HS3["upload CSV to S3<br/>COPY into table"]
    end
    HS3 --> HSF[("HOME_DEPOT")]
```

- The asset uses file-name partitions in a `DynamicPartitionsDefinition` named `retailer_pos_returns_home_depot`.
- `SingleDataSetConfig` in `assets/_common.py` builds that definition. It derives the data set name `home_depot`.
- The asset reads the sheet named `Sheet1`. The run fails if the file has no such sheet.
- `_source_row_number` is the Excel row number of each data row. The first data row is row 2.
- Column names lose the ` $` and ` %` suffixes. Spaces become underscores, and the name becomes lower case.
- The asset drops the row where `row_labels` is `Grand Total`.
- The asset drops each row where `rtv_units` is empty.
- The table has an explicit schema from `create_table_home_depot.sql`, not an inferred one.
- The asset calls `copy_data_frame_to_snowflake` in `assets/_common.py`. The Walmart US asset calls it too.
- The sensor adds every listed file name as a partition key. It requests one run for each name.
- The run key is the file name. The sensor does not filter the listing, as for Costco.

### Target Job

The `retailer_pos_returns_target` job has one asset: `target_snowflake`. The asset does all steps in one run.

The `retailer_pos_returns_target_sensor` sensor starts the job. It lists the `Target Data` folder once per day.

```mermaid
flowchart LR
    TSENSOR["retailer_pos_returns_target_sensor<br/>daily scan"] --> TASSET
    subgraph TAsset["target_snowflake (one asset, one run)"]
        TASSET["download file from SFTP"] --> TREAD["read CSV with pandas<br/>add _source_row_number"]
        TREAD --> TCLEAN["rename columns<br/>drop empty rows, parse date, remove $ and commas"]
        TCLEAN --> TS3["upload CSV to S3<br/>COPY into table"]
    end
    TS3 --> TSF[("TARGET_DATA")]
```

- The asset uses file-name partitions in a `DynamicPartitionsDefinition` named `retailer_pos_returns_target_data`.
- `SingleDataSetConfig` in `assets/_common.py` builds that definition. It derives the data set name `target_data` from the folder name.
- The asset reads the file as CSV. It does not read a sheet.
- `_source_row_number` is the spreadsheet row number of each data row. The first data row is row 2.
- A dictionary maps each source column name to a snake_case name. A name not in the dictionary stays unchanged.
- The asset drops each row where `return_units_guest_returns` and `return_dollars_guest_returns` are all empty.
- The asset parses `date` with the format `%m-%d-%Y`.
- The asset removes `$` and `,` from the four unit and dollar columns. It skips a column that is not text.
- The table has an explicit schema from `create_table_target_data.sql`, not an inferred one.
- The asset calls `copy_data_frame_to_snowflake` in `assets/_common.py`. The Walmart US and Home Depot assets call it too.
- The sensor adds every listed file name as a partition key. It requests one run for each name.
- The run key is the file name. The sensor does not filter the listing, as for Costco.

### Sam's Club Job

The `retailer_pos_returns_sams_club` job has one asset: `sams_club_snowflake`. The asset does all steps in one run.

The `retailer_pos_returns_sams_club_sensor` sensor starts the job. It lists the `Sam's Club` folder once per day.

```mermaid
flowchart LR
    SSENSOR["retailer_pos_returns_sams_club_sensor<br/>daily scan, YTD file names only"] --> SASSET
    subgraph SAsset["sams_club_snowflake (one asset, one run)"]
        SASSET["download file from SFTP"] --> SREAD["read sheet 1 with pandas<br/>header on row 11"]
        SREAD --> SRENAME["rename columns<br/>add _source_row_number"]
        SRENAME --> SS3["upload CSV to S3<br/>COPY into table"]
    end
    SS3 --> SSF[("SAMS_CLUB")]
```

- The asset uses file-name partitions in a `DynamicPartitionsDefinition` named `retailer_pos_returns_sams_club`.
- `SingleDataSetConfig` in `assets/_common.py` builds that definition. It derives the data set name `sams_club` from the folder name.
- The name derivation removes apostrophes before it replaces spaces with underscores.
- The asset reads the sheet named `1`. The header is on Excel row 11 (`header=10`, 0-based).
- `_source_row_number` is the Excel row number of each data row. The first data row is row 12.
- A function renames each column. It removes ` [ Item Own Items ]` and ` (helper)`, and it replaces `B&M` with `brick_and_mortar`.
- The function replaces `+` with `plus` and `%` with `percent`. It trims spaces, replaces spaces with underscores, and lowers the case.
- The table has an explicit schema from `create_table_sams_club.sql`, not an inferred one.
- The asset calls `copy_data_frame_to_snowflake` in `assets/_common.py`. The Walmart US, Home Depot and Target assets call it too.
- The sensor calls `_detect_files` with the required substring `YTD`. It keeps only file names that contain `YTD`.
- The sensor ignores older files that are not YTD files. The code comment records this decision.
- The sensor adds each retained file name as a partition key. It requests one run for each name.
- The run key is the file name.

### CTC Job

The `retailer_pos_returns_ctc` job has one asset: `ctc_snowflake`. The asset does all steps in one run.

The `retailer_pos_returns_ctc_sensor` sensor starts the job. It lists the `CTC` folder once per day.

```mermaid
flowchart LR
    CSENSOR["retailer_pos_returns_ctc_sensor<br/>daily scan"] --> CASSET
    subgraph CAsset["ctc_snowflake (one asset, one run)"]
        CASSET["download file from SFTP"] --> CREAD["read Report_2 with pandas<br/>header on row 3"]
        CREAD --> CCLEAN["rename columns<br/>number rows by Excel row"]
        CCLEAN --> CS3["upload CSV to S3<br/>COPY into table"]
    end
    CS3 --> CSF[("CTC")]
```

- The asset uses file-name partitions in a `DynamicPartitionsDefinition` named `retailer_pos_returns_ctc`.
- `SingleDataSetConfig` in `assets/_common.py` builds that definition. It derives the data set name `ctc` from the folder name.
- The asset reads the sheet named `Report_2`. The header is on Excel row 3 (`header=2`, 0-based).
- `_source_row_number` is the Excel row number of each data row. The first data row is row 4.
- A function renames each column. It replaces `#` and `No.` with `number`, and it replaces `N/A` with `not_applicable`.
- The function removes parentheses. It trims spaces, replaces spaces with underscores, and lowers the case.
- The shared loader serializes the renamed data as CSV in memory before uploading it to S3.
- The table has an explicit schema from `create_table_ctc.sql`, not an inferred one.
- The asset calls `copy_data_frame_to_snowflake` in `assets/_common.py`. The other single-file assets call it too.
- The sensor adds every listed file name as a partition key. It requests one run for each name.
- The run key is the file name. The sensor does not filter the listing, as for Costco.

---

## Snowflake Tables

All tables live in the `RETAILER_POS_RETURNS` schema. The registered jobs load the tables below.

Each Costco job loads two tables in the same schema. Each table has a primary key that includes `_file_name`.

| Table | Purpose | Primary Key |
|-------|---------|-------------|
| `RETAILER_POS_RETURNS.COSTCO_US_DEDUCTION_NOTICES` | Costco US deduction notice headers | `_file_name`, `start_row_number` |
| `RETAILER_POS_RETURNS.COSTCO_US_ITEMS` | Costco US deduction notice line items | `_file_name`, `notice_start_row_number`, `item_row_number` |
| `RETAILER_POS_RETURNS.COSTCO_CA_DEDUCTION_NOTICES` | Costco CA deduction notice headers | `_file_name`, `start_row_number` |
| `RETAILER_POS_RETURNS.COSTCO_CA_ITEMS` | Costco CA deduction notice line items | `_file_name`, `notice_start_row_number`, `item_row_number` |

Each items table has a foreign key to its notices table on `_file_name` and the notice start row.

Snowflake does not enforce these constraints.

The Walmart US job loads one more table in the same schema.

| Table | Purpose | Primary Key |
|-------|---------|-------------|
| `RETAILER_POS_RETURNS.WALMART_US` | Walmart US POS returns and customer returns by item and day | `_file_name`, `_source_row_number` |

The Walmart Canada job loads one more table in the same schema.

| Table | Purpose | Primary Key |
|-------|---------|-------------|
| `RETAILER_POS_RETURNS.WALMART_CANADA` | Walmart Canada POS sales and customer returns by Walmart week and vendor stock number | `_file_name`, `_source_row_number` |

The table has the columns `wm_week`, `vendor_stk_nbr`, `pos_sales`, `pos_qty`, `cust_def_qty` and `cust_def_cost`.

It also has `str_rc_qty`, `str_dc_claim_retail`, `total_customer_item_return` and `total_customer_return_cost`.

The last column is the only nullable data column. The table also has `_file_name`, `_source_row_number` and `_loaded_at`.

The Home Depot job loads one more table in the same schema.

| Table | Purpose | Primary Key |
|-------|---------|-------------|
| `RETAILER_POS_RETURNS.HOME_DEPOT` | Home Depot return-to-vendor (RTV) units, cost and rate by row label | `_file_name`, `_source_row_number` |

The table has the columns `row_labels`, `rtv_units`, `rtv_cost`, `rtv_cost_ly`, `rtv_rate` and `rtv_rate_ly`.

It also has `_file_name`, `_source_row_number` and `_loaded_at`.

The Target job loads one more table in the same schema.

| Table | Purpose | Primary Key |
|-------|---------|-------------|
| `RETAILER_POS_RETURNS.TARGET_DATA` | Target guest return and sales units and dollars by item and date | `_file_name`, `_source_row_number` |

The table has the columns `date`, `manufacturing_style`, `barcode_upc`, `dpci`, `item_description`, `return_units_guest_returns`, `return_dollars_guest_returns`, `sales_units` and `sales_dollars`.

It also has `_file_name`, `_source_row_number` and `_loaded_at`.

The Sam's Club job loads one more table in the same schema.

| Table | Purpose | Primary Key |
|-------|---------|-------------|
| `RETAILER_POS_RETURNS.SAMS_CLUB` | Sam's Club item attributes, sales, inventory, e-commerce and return measures by item | `_file_name`, `_source_row_number` |

The table has 108 source columns in snake_case, such as `sales_$`, `return_qty` and `return_rate`.

It also has `_file_name`, `_source_row_number` and `_loaded_at`.

The CTC job loads one more table in the same schema.

| Table | Purpose | Primary Key |
|-------|---------|-------------|
| `RETAILER_POS_RETURNS.CTC` | CTC product attributes, POS, inventory, purchase, defect and return measures by product | `_file_name`, `_source_row_number` |

The table has product columns such as `week`, `vendor_entity_number`, `fob_number`, `product_number` and `brand_name`.

It has paired this-year and last-year measure columns, such as `pos_units_ty` and `pos_units_ly`.

It also has `_file_name`, `_source_row_number` and `_loaded_at`.

---

## Jobs and Schedules

| Job | Trigger | Interval | Notes |
|-----|---------|----------|-------|
| `retailer_pos_returns_costco_us` | `retailer_pos_returns_costco_us_sensor` | Daily (`SENSOR_INTERVAL_SECONDS`) | Runs the `costco_us_snowflake` asset for one file-name partition. The sensor requests one run for each listed file |
| `retailer_pos_returns_costco_ca` | `retailer_pos_returns_costco_ca_sensor` | Daily (`SENSOR_INTERVAL_SECONDS`) | Runs the `costco_ca_snowflake` asset for one file-name partition. The sensor requests one run for each listed file |
| `retailer_pos_returns_walmart_us` | `retailer_pos_returns_walmart_us_sensor` | Daily (`SENSOR_INTERVAL_SECONDS`) | Runs the `walmart_us_snowflake` asset for one file-name partition. The sensor requests one run for each listed file |
| `retailer_pos_returns_walmart_canada` | `retailer_pos_returns_walmart_canada_sensor` | Daily (`SENSOR_INTERVAL_SECONDS`) | Runs the `walmart_canada_snowflake` asset for one file-name partition. The sensor requests one run for each listed file |
| `retailer_pos_returns_home_depot` | `retailer_pos_returns_home_depot_sensor` | Daily (`SENSOR_INTERVAL_SECONDS`) | Runs the `home_depot_snowflake` asset for one file-name partition. The sensor requests one run for each listed file |
| `retailer_pos_returns_target` | `retailer_pos_returns_target_sensor` | Daily (`SENSOR_INTERVAL_SECONDS`) | Runs the `target_snowflake` asset for one file-name partition. The sensor requests one run for each listed file |
| `retailer_pos_returns_sams_club` | `retailer_pos_returns_sams_club_sensor` | Daily (`SENSOR_INTERVAL_SECONDS`) | Runs the `sams_club_snowflake` asset for one file-name partition. The sensor requests one run for each file with `YTD` in its name |
| `retailer_pos_returns_ctc` | `retailer_pos_returns_ctc_sensor` | Daily (`SENSOR_INTERVAL_SECONDS`) | Runs the `ctc_snowflake` asset for one file-name partition. The sensor requests one run for each listed file |

### Partitions

The registered jobs use dynamic partitions.

Each Costco job uses its own `DynamicPartitionsDefinition`:

- `retailer_pos_returns_costco_us`
- `retailer_pos_returns_costco_ca`

The Walmart US job uses a `DynamicPartitionsDefinition` named `retailer_pos_returns_walmart_us`.

The Walmart Canada job uses a `DynamicPartitionsDefinition` named `retailer_pos_returns_walmart_canada`.

The Home Depot job uses a `DynamicPartitionsDefinition` named `retailer_pos_returns_home_depot`.

The Target job uses a `DynamicPartitionsDefinition` named `retailer_pos_returns_target_data`.

The Sam's Club job uses a `DynamicPartitionsDefinition` named `retailer_pos_returns_sams_club`.

The CTC job uses a `DynamicPartitionsDefinition` named `retailer_pos_returns_ctc`.

Each partition key is a file name from one of the eight SFTP folders listed under Data Sources.

`Config` builds each Costco partitions definition name from the domain and the country code.

`SingleDataSetConfig` builds the Walmart US, Walmart Canada, Home Depot, Target, Sam's Club and CTC names from the domain and the folder name.

Each of these sensors adds one key for each file in its folder on every tick. No manual step is needed.

---

## Module Structure

```
sharkninja/retailer_pos_returns/
|-- __init__.py
|-- _common.py             # Abstract Config base class (sftp_dir), shared by the Costco, Walmart US, Walmart Canada, Home Depot, Target, Sam's Club and CTC jobs
|-- _constants.py          # Domain name, SFTP root directory, sensor interval
|-- definitions.py         # Eight file-name sensors (_detect_files), eight jobs, SFTP resource, Dagster defs
|-- retailer_pos_returns.md
|-- assets/
|   |-- __init__.py
|   |-- _common.py         # Shared download directory, file-name partition definition, SingleDataSetConfig, download_file, copy_data_frame_to_snowflake, copy_partition_to_snowflake
|   |-- costco.py          # Shared Costco code: Config, pipe, file parser
|   |-- costco_ca.py       # Costco CA job: costco_ca_snowflake asset, built from costco.Config("ca")
|   |-- costco_us.py       # Costco US job: costco_us_snowflake asset, built from costco.Config("us")
|   |-- ctc.py             # CTC job: ctc_snowflake asset, built from SingleDataSetConfig("CTC")
|   |-- home_depot.py      # Home Depot job: home_depot_snowflake asset, built from SingleDataSetConfig("Home Depot")
|   |-- sams_club.py       # Sam's Club job: sams_club_snowflake asset, built from SingleDataSetConfig("Sam's Club")
|   |-- target.py          # Target job: target_snowflake asset, built from SingleDataSetConfig("Target Data")
|   |-- walmart_canada.py  # Walmart Canada job: walmart_canada_snowflake asset, built from SingleDataSetConfig("Walmart Canada")
|   |-- walmart_us.py      # Walmart US job: walmart_us_snowflake asset, built from SingleDataSetConfig("Walmart US")
|-- sql/
|   |-- .sqlfluff
|   |-- create_table_costco_ca_deduction_notices.sql # Costco CA notices table
|   |-- create_table_costco_ca_items.sql # Costco CA items table
|   |-- create_table_costco_us_deduction_notices.sql # Costco US notices table
|   |-- create_table_costco_us_items.sql # Costco US items table
|   |-- create_table_walmart_us.sql # Walmart US table
|   |-- create_table_walmart_canada.sql # Walmart Canada table
|   |-- create_table_home_depot.sql # Home Depot table
|   |-- create_table_target_data.sql # Target table
|   |-- create_table_sams_club.sql # Sam's Club table
|   |-- create_table_ctc.sql # CTC table
```
