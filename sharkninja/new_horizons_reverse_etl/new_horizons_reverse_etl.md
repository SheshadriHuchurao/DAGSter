# New Horizons Reverse ETL

Dagster pipeline for moving New Horizons outbound S3 files to the New Horizons SFTP site.

---

## Overview

This module watches New Horizons outbound files in S3 and pushes each changed file to the New Horizons SFTP site.

The asset reads each object into memory, compresses it as a ZIP file, and writes the ZIP to the mapped SFTP directory.

A sensor creates one run for each new or updated object key. The module does not load data to Snowflake.

The sensor ignores keys that contain `di_so`, keys that contain `ship_to`, and directory placeholder keys.

### Data Sources

| S3 prefix | SFTP directory | Notes |
|----------|----------------|-------|
| `data/global_data_etl/oracle_test/outbound_data_shares/new_horizon` | `NewHorizons/NewHorizonsTest/oracle_test` | Test Oracle outbound files |
| `data/global_data_etl/oracle_dev3/outbound_data_shares/new_horizon` | `NewHorizons/NewHorizonsTest/oracle_dev3` | Dev3 Oracle outbound files |
| `data/global_data_etl/oracle_dev5/outbound_data_shares/new_horizon` | `NewHorizons/NewHorizonsTest/oracle_dev5` | Dev5 Oracle outbound files |
| `data/global_data_etl/oracle_dev6/outbound_data_shares/new_horizon` | `NewHorizons/NewHorizonsTest/oracle_dev6` | Dev6 Oracle outbound files |
| `data/global_data_etl/oracle_dev10/outbound_data_shares/new_horizon` | `NewHorizons/NewHorizonsTest/oracle_dev10` | Dev10 Oracle outbound files |
| `data/global_data_etl/test/outbound_data_shares/new_horizon` | `NewHorizons/NewHorizonsTest` | Shared test outbound files |
| `data/global_data_etl/prod/outbound_data_shares/new_horizon` | `NewHorizons/NewHorizons/Oracle_Prod` | Production outbound files |

### Source File Cadence

- The code does not define an upstream publish calendar for these files.
- The sensor reacts to any new or updated object under the mapped prefixes.

---

## Architecture

The asset graph has one asset and no upstream Dagster asset dependencies.

```mermaid
flowchart LR
    subgraph src["Source prefixes in S3"]
        S1["oracle_test"]
        S2["oracle_dev3"]
        S3["oracle_dev5"]
        S4["oracle_dev6"]
        S5["oracle_dev10"]
        S6["test"]
        S7["prod"]
    end

    subgraph asset["Dagster asset"]
        A1["new_horizons_reverse_etl"]
    end

    subgraph dest["Target SFTP directories"]
        D1["NewHorizons/NewHorizonsTest/oracle_test"]
        D2["NewHorizons/NewHorizonsTest/oracle_dev3"]
        D3["NewHorizons/NewHorizonsTest/oracle_dev5"]
        D4["NewHorizons/NewHorizonsTest/oracle_dev6"]
        D5["NewHorizons/NewHorizonsTest/oracle_dev10"]
        D6["NewHorizons/NewHorizonsTest"]
        D7["NewHorizons/NewHorizons/Oracle_Prod"]
    end

    S1 --> A1 --> D1
    S2 --> A1 --> D2
    S3 --> A1 --> D3
    S4 --> A1 --> D4
    S5 --> A1 --> D5
    S6 --> A1 --> D6
    S7 --> A1 --> D7
```

Each run uses the same per-object transfer flow.

```mermaid
flowchart LR
    OBJ["Changed S3 object"] --> READ["Read bytes from S3"]
    READ --> ZIP["Create ZIP in memory"]
    ZIP --> SFTP["Open SFTP session"]
    SFTP --> WRITE["Write ZIP to target path"]
```

---

## Jobs and Schedules

| Job | Assets | Schedule (UTC) | Cron | Notes |
|-----|--------|----------------|------|-------|
| `new_horizons_reverse_etl_job` | `new_horizons_reverse_etl` | None | None | Started by `new_horizons_reverse_etl_sensor` for each new or updated S3 object |

The module has no `ScheduleDefinition` and no partitioned schedule.

The sensor stores object timestamps in its cursor and requests a run when a key is new or its timestamp changes.

---

## Module Structure

```
sharkninja/new_horizons_reverse_etl/
|-- __init__.py
|-- constants.py                      # Module constants and source-to-destination map
|-- definitions.py                    # Dagster Definitions for assets, job, and sensor
|-- new_horizons_reverse_etl.md
|-- assets/
|   |-- __init__.py
|   |-- new_horizons_reverse_etl.py   # S3 -> ZIP -> SFTP asset
|-- jobs/
|   |-- __init__.py                   # Asset job definition
|-- sensors/
|   |-- __init__.py                   # S3 change sensor and run config builder
```