# EMEA POS

Dagster pipeline that lifts point-of-sale EDI files dropped by EMEA retailers on an SFTP server into S3.

---

## Overview

A sensor polls a single SFTP drop directory shared by four EMEA retailers, adds each new `.edi` file as a dynamic partition, and triggers a run that downloads the file locally, uploads it to a retailer-specific S3 folder, and (in production only) archives it on the SFTP server. The sensor applies retailer-specific filtering: only files from four known company prefixes are picked up, and a duplicate-Saturday rule for Currys drops a second same-day file rather than ingesting it twice.

### Data Sources

| Pipeline | Source | Filename Prefix | S3 Folder | Description |
|----------|--------|------------------|-----------|-------------|
| EMEA POS | SFTP drop directory | `41109` | `currys_uk` | Currys (UK) POS EDI files |
| EMEA POS | SFTP drop directory | `41114` | `jlp_uk` | John Lewis Partnership (UK) POS EDI files |
| EMEA POS | SFTP drop directory | `45221` | `euronicsdaily_de` | Euronics Daily (Germany) POS EDI files |
| EMEA POS | SFTP drop directory | `41261` | `expert_za` | Expert (South Africa) POS EDI files |

### Source File Cadence

Cadence could not be verified against Snowflake because this module does not load into Snowflake; it only lands files in S3. Based on the sensor logic in `definitions.py`:

- The sensor polls the SFTP drop directory every 5 minutes and picks up any new `.edi` file starting with one of the four known company prefixes.
- Currys (`41109`) is known to sometimes drop two files on the same Saturday; the sensor keeps only the earlier (by modification time) of the two and skips the second, using the archive directory's retained modification times to recognize an already-claimed Saturday across sensor ticks and deployments.
- No other day-of-week or lag pattern is asserted in the code; this would need to be verified by watching actual SFTP drop timestamps over several weeks. Flagging this as unverified.

---

## Architecture

```mermaid
flowchart LR
    subgraph Extract
        emea_pos_local["emea_pos_local<br/>(download from SFTP)"]
    end
    subgraph Land
        emea_pos_in_s3_bucket["emea_pos_in_s3_bucket<br/>(upload to S3)"]
    end
    subgraph Publish
        emea_pos_archived["emea_pos_archived<br/>(move on SFTP, PROD only)"]
    end

    emea_pos_local --> emea_pos_in_s3_bucket --> emea_pos_archived
```

```mermaid
flowchart LR
    sftp["Retailer SFTP drop directory"] -->|download| local["Local tmp file"]
    local -->|s3_client.upload_file| s3["S3 bucket: raw/&lt;folder&gt;/edi/&lt;file&gt; (COPY, no merge key)"]
    s3 -.->|triggers archive, PROD only| archive["SFTP /archive directory"]
```

The load is a straight file copy (no Snowflake stage, no MERGE key): each partition is one file, uploaded once to `raw/<folder>/edi/<cleaned_file_name>` in the S3 bucket named by the module's S3 bucket configuration. There is no downstream Snowflake table in this module.

---

## Jobs and Sensors

| Job / Sensor | Trigger | Notes |
|--------------|---------|-------|
| `emea_pos_sftp_to_s3` | `emea_pos_sensor` (event-driven, polls every 5 minutes) | Not a cron schedule; the sensor lists the SFTP drop directory and requests one run per new, filtered `.edi` file. |

### Partitions and Backfill

Partitions are dynamic (`dagster.DynamicPartitionsDefinition(name="file_name")`), one partition per SFTP file name, added by the sensor itself rather than defined by a fixed range. There is no time-window backfill concept here.

Re-running a partition behaves differently by environment, because only production moves files:

- **Outside production** the file stays in the drop directory, so re-running the whole partition downloads and uploads it again.
- **In production** a completed run has moved the file into `/archive`. `emea_pos_local` downloads by file name from the drop directory, so re-running the whole partition fails at that first asset - the file has to be put back in the drop directory first.
- **Re-materializing `emea_pos_archived` on its own** settles rather than failing. The file is gone from the drop directory but present in the archive, and `sftp.archive` reports the archived path for that case instead of moving anything.

```mermaid
flowchart TD
    sensor["emea_pos_sensor tick"] -->|list SFTP dir, filter by prefix and Currys Saturday rule| newfiles["New filtered file names"]
    newfiles -->|build_add_request| partitions["Dynamic partitions added, one per file_name"]
    partitions -->|RunRequest per file| run["emea_pos_sftp_to_s3 run"]
```

---

## Module Structure

```
sharkninja/emea_pos/
|-- __init__.py
|-- _assets.py       # emea_pos_local, emea_pos_in_s3_bucket, emea_pos_archived
|-- _common.py       # partitions_def
|-- _constants.py    # Domain name, SFTP paths, prefix-to-folder mapping, time zone
|-- definitions.py   # Sensor, job, resource, and Currys duplicate-Saturday filtering
|-- emea_pos.md
```
