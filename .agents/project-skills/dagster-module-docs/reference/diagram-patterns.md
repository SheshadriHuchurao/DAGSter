# Diagram patterns (copy-paste Mermaid templates)

Reusable Mermaid blocks for the `dagster-module-docs` skill's architecture
diagrams. Replace the
`<...>` placeholders. Keep node text with special characters quoted, and keep
each diagram under ~25 nodes.

Archetypes covered:

1. Asset-dependency flowchart (HTTP API -> S3 -> Snowflake)
2. System data-flow (sequence diagram)
3. Fan-out (same chain per shop / region / marketplace)
4. Jobs and schedules mapping
5. SFTP / S3 file-drop archetype
6. Snowflake export archetype (Snowflake -> S3 / SFTP / SharePoint)
7. Daily-partitioned pipeline
8. Backfill over a date range (sequence)
9. Two-dimensional partition (date x unit)

---

## 1. Asset-dependency flowchart (API -> S3 -> Snowflake)

```mermaid
flowchart LR
    subgraph Auth
        TOK["access_token"]
    end
    subgraph Extract
        FILES["<entity>_files<br/>download to local"]
    end
    subgraph Land
        S3["<entity>_in_s3<br/>upload to S3"]
    end
    subgraph Stage
        STG["snowflake_stage_and_table<br/>create table + stage"]
    end
    subgraph Load
        LOAD["load_<entity>_to_snowflake<br/>MERGE on <key>"]
    end

    TOK --> FILES --> S3 --> STG --> LOAD --> SF[("Snowflake<br/><schema>.<table>")]
```

Swap the Load node label for the real semantics:
`COPY`, `TRUNCATE + COPY`, `MERGE on <key>`, or `DELETE window + COPY`.

---

## 2. System data-flow (sequence)

```mermaid
sequenceDiagram
    participant DG as Dagster run
    participant API as <source> API
    participant S3 as S3 (<prefix>)
    participant SF as Snowflake (<schema>.<table>)

    DG->>API: authenticate + paginate (rate-limited)
    API-->>DG: JSON pages
    DG->>S3: write files (<prefix>/...)
    DG->>SF: create stage over prefix
    DG->>SF: <COPY | MERGE on key | TRUNCATE+COPY>
    SF-->>DG: rows loaded
```

---

## 3. Fan-out (same chain per unit)

Use when one chain repeats per shop / region / marketplace. Draw one chain plus
this fan-out, and state the count.

```mermaid
flowchart LR
    UNIT["1 asset chain<br/>Auth -> Extract -> Land -> Stage -> Load"]
    UNIT --> N["x N units<br/>(e.g. 13 shops:<br/>de_shark_clean, es_ninja_kitchen, ...)"]
    N --> SF[("Shared Snowflake<br/>one schema per unit")]
```

---

## 4. Jobs and schedules mapping

Prefer a table when there are more than ~6 jobs:

| Job | Assets (selection) | Time | Cron |
|-----|--------------------|------|------|
| `<domain>_<name>_job` | `load_<entity>_to_snowflake` + upstream | 05:00 ET | `0 5 * * *` |

Small graph form:

```mermaid
flowchart LR
    SCH["schedule<br/>05:00 ET (0 5 * * *)"] --> JOB["<domain>_<name>_job"]
    JOB --> SEL["selection:<br/>load_<entity> + upstream"]
```

---

## 5. SFTP / S3 file-drop archetype

```mermaid
flowchart LR
    subgraph Source
        DROP["upstream drops files<br/>SFTP / partner bucket"]
    end
    SENSOR["sensor / schedule<br/>detects new files"] --> FETCH["download_file_from_sftp"]
    DROP --> FETCH --> S3["upload_to_s3"] --> STG["stage + table"] --> LOAD["COPY into Snowflake"] --> SF[("Snowflake")]
```

Add a `%% cadence:` comment noting verified drop rhythm and lag if known.

---

## 6. Snowflake export archetype (Snowflake -> out)

```mermaid
flowchart LR
    SF[("Snowflake<br/>source query")] --> EXTRACT["run query<br/>write file"]
    EXTRACT --> DEST{"destination"}
    DEST --> S3["S3"]
    DEST --> SFTP["SFTP"]
    DEST --> SP["SharePoint"]
```

---

## 7. Daily-partitioned pipeline

```mermaid
flowchart LR
    subgraph unpart["Unpartitioned"]
        TOK["access_token"]
    end
    subgraph daily["DailyPartitionsDefinition (1 key = 1 day)"]
        FILES["<entity>_files<br/>fetch day=D"] --> S3["<entity>_in_s3<br/>write date=D/ prefix"] --> LOAD["load<br/>DELETE date=D then COPY day=D"]
    end
    TOK -. "all days map to one token" .-> FILES
    LOAD --> SF[("Snowflake<br/>partitioned by date")]
```

---

## 8. Backfill over a date range (sequence)

```mermaid
sequenceDiagram
    actor U as User
    participant DG as Dagster backfill
    participant API as <source> API
    participant S3 as S3 (date=D/)
    participant SF as Snowflake

    U->>DG: backfill <start> .. <end>
    Note over DG: expands to one run per day
    loop each day D (concurrency-limited)
        DG->>API: fetch day = D (rate-limited)
        API-->>DG: records for D (or skip out-of-range)
        DG->>S3: write date=D/ files
        DG->>SF: DELETE date=D then COPY date=D/
    end
    DG-->>U: per-day status grid (gaps visible)
```

---

## 9. Two-dimensional partition (date x unit)

```mermaid
flowchart LR
    subgraph mp["MultiPartitionsDefinition"]
        DIM1["date: daily"]
        DIM2["unit: <n> static keys"]
    end
    mp --> KEYS["key = (date, unit)"]
    KEYS --> BF["one backfill = date range<br/>across all units"]
```
