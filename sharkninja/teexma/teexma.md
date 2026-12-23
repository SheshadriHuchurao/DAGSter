# TEEXMA

Full snapshots of TEEXMA test data from the Bassetti TxBusinessRest API, loaded into Snowflake once a day.

---

## Overview

TEEXMA is the SharkNinja LIMS. It holds DQTP plans, test requests, lab requests, tests, results, and protocol requests.

The API has no change tracking. Each run reads all records and replaces the Snowflake tables.

Confidential DQTP projects and test requests never go to Snowflake. No setting disables this filter.

The module also removes the records below them: lab requests, tests, samples, KPI and RPN rows, protocol requests, log events and GRR requests.

- Kept records lose their links to removed records.
- The run logs the number of records it dropped.
- The API returns values of objects that it does not list. The run drops them for each object type. It logs a warning.
- The run drops them before it checks that each object type has values.
- The filter checks listed objects only, so it would miss those values.
- The run removes the ids of these hidden objects from all link lists, after the filter ran.
- The run drops a link row when it holds only hidden ids.

The module excludes the fields and records that hold personal data. Free text can still name a person:

- It does not read the people records (Contacts and Distribution Lists).
- It does not read e-mail fields (data type 110) or fields with "phone" in their name.
- Links to people, for example Requester or Technician, stay as bare ids with no person record behind them.
- It does not read History fields (`SKIPPED_FIELD_NAMES`). They are audit trails that name the person behind each step.
- It does not read the "Planning - Users And Load" grid (`SKIPPED_TABLE_TYPE_IDS`). It holds person names and their workload.
- It does not read Companies Comment, Website, Address or Contacts (`SKIPPED_TYPE_FIELDS`). They can hold an outside contact's name, e-mail or phone.
- Other free text can name a person. In the 2026-11-06 extract, about 2-3% of Log Events Comment and Summary values do, and 1 Test Requests Comment.

Access to the TEEXMA schemas follows the standard grants of the DBT repo.

The filter also drops records whose parent the account cannot read, and the records below them.

- The integration account cannot read all confidential projects.
- In the 2026-11-06 extract, the filter drops 802 records for this reason.
- They are 507 KPI rows, 158 Individual Samples, 132 RPN rows and 5 Protocol Requests.
- The hidden KPIs describe an unreleased product line.

### Data Sources

| Pipeline | API Platform | Endpoint | Description |
|----------|-------------|----------|-------------|
| `teexma` | `sharkninja-lims.teexma.com` | `/TxAuthentication/api/Manual` | Login. Returns a bearer token. |
| `teexma` | `sharkninja-lims.teexma.com` | `/TxBusinessRest/api/Structure/objecttype` | Object type metadata |
| `teexma` | `sharkninja-lims.teexma.com` | `/TxBusinessRest/api/Structure/attribute` | Attribute metadata |
| `teexma` | `sharkninja-lims.teexma.com` | `/TxBusinessRest/api/Structure/tabletype` | Table type metadata, for example the test results grid |
| `teexma` | `sharkninja-lims.teexma.com` | `/TxBusinessRest/api/Structure/unit` | Units of measure |
| `teexma` | `sharkninja-lims.teexma.com` | `/TxBusinessRest/api/Structure/linkType` | Link types, with source and target object types |
| `teexma` | `sharkninja-lims.teexma.com` | `/TxBusinessRest/api/Objects/read/childrens` | Objects of one object type, and pick-list values |
| `teexma` | `sharkninja-lims.teexma.com` | `/TxBusinessRest/api/Objects/ids/attributes/ids` | Attribute values of a set of objects |

The module reads 28 object types:

- Test flow: DQTP Projects, Test Requests, Lab Requests, Tests, and Protocol Requests.
- Test definitions and samples: Test Library, KPI, Group of Samples, and Individual Samples.
- Reference data: Model Number, Component, Product Categories, and Laboratories.
- Linked reference records:
  - Factories, Countries and Business Unit.
  - Test Types Categories, Product Categories Codes, and the link records between them.
  - Storage Areas.
- Other linked records: Companies, Equipment, Authorizations, Log Events, RPN and GRR Request.
- Records that only Equipment links to: Equipment Interventions and Equipment Families.

The loaded records link to all of these, so without them those links are bare ids.

Not loaded:

- People: Contacts and Distribution Lists hold personal data. Unavailability only links to Contacts.
- Consumable Materials, Batches and Log Batch Transaction: no loaded type links to them.
- The system types Information, Portals and Increments.

In the confidential filter, RPN follows its DQTP. Log Events follow their Protocol Request.

A GRR Request's link to its Protocol Request has no tag, so the filter reads that field by its id (`UNTAGGED_PARENT_LINKS`).

The filter also follows the Protocol Request's list of GRR Requests (`CHILD_LIST_LINKS`).

---

## Architecture

```mermaid
flowchart LR
    subgraph Extract and land
        teexma_files_in_s3["teexma_files_in_s3 (full snapshot, extracted and uploaded in one step)"]
    end
    subgraph Stage
        teexma_snowflake_stages["teexma_snowflake_stages (8 tables, 8 stages)"]
    end
    subgraph Load
        teexma_load_to_snowflake["teexma_load_to_snowflake (8 tables, one transaction)"]
    end
    teexma_files_in_s3 --> teexma_snowflake_stages --> teexma_load_to_snowflake
```

```mermaid
flowchart LR
    api["TEEXMA TxBusinessRest API"] -->|"GET, chunked, no people records, confidential trees removed"| local["Temporary local files and row counts"]
    local -->|"upload to a new run folder, then delete run folders older than 6 hours"| s3["S3 bucket"]
    s3 -->|"stage per data set"| stage["Snowflake stage"]
    stage -->|"TRUNCATE + COPY INTO for 8 tables, commit if row counts match"| tables["TEEXMA tables"]
```

---

## Snowflake Tables

All tables are in the `TEEXMA` schema. Each table has one `record VARIANT` column and a `_loaded_at TIMESTAMP_TZ NOT NULL` column.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `TEEXMA.OBJECT_TYPES` | One row for each object type | Replace |
| `TEEXMA.ATTRIBUTES` | One row for each attribute, with its object type and data type | Replace |
| `TEEXMA.TABLE_TYPES` | Table types and their series, for example "Tests - Results" | Replace |
| `TEEXMA.UNITS` | Units of measure | Replace |
| `TEEXMA.LINK_TYPES` | Link types, with source and target object types | Replace |
| `TEEXMA.ENUM_VALUES` | Values of each pick-list, for example statuses and confidentiality | Replace |
| `TEEXMA.OBJECTS` | One row for each record of the 28 object types, without folders | Replace |
| `TEEXMA.ATTRIBUTE_VALUES` | One row for each object and attribute that has a value | Replace |

Schema details:

- Each object type has its own attributes. The tables keep the raw API record, so a new TEEXMA attribute does not change the table schema.
- `ATTRIBUTE_VALUES.record` holds `idObject`, `idAttribute`, `$type`, and the value. Links and pick-lists use `linkedIds`.
- Decimal values use `min`, `mean`, and `max`. Table values, for example test results, use `series[].values[]`.
- File attributes hold file metadata only (`name`, `lastModificationDate`, `idArchivedFile`). The module does not download files.
- The module does not read layout attributes (data types 13 and -2).
- The module does not read e-mail (data type 110, `SKIPPED_DATA_TYPES_PERSONAL`) or phone fields (`SKIPPED_NAME_FRAGMENTS`).

---

## Jobs and Schedules

| Job | Schedule (`America/New_York`) | Cron | Notes |
|-----|-------------------------------|------|-------|
| `teexma_ingest` | Daily at 06:00 | `0 6 * * *` | The business asked for daily at minimum. The business decides on a higher frequency later. |

- A run makes one objects call per object type, plus chunked values calls. The values calls run 3 at a time (`MAX_PARALLEL_REQUESTS`).
- The schedule skips a tick while a previous run is in progress.
- Run TEEXMA through the schedule only. Two runs at the same time can mix S3 run folders and Snowflake loads.
- One step extracts the snapshot to a local folder and uploads it. The step always removes the local folder, because free text can name a person.
- The run stops before S3 changes if the API returns no records for a data set, an object type, or its values.
- S3 files sit under `<env>/teexma/<data_set>/<run_folder>/`, where `<env>` is `prod`, `stg` or `dev/<user>`, so environments never share files.
- After the upload, the S3 step deletes other runs' folders older than 6 hours. It keeps newer folders, because an overlapping run can use them.
- The run fails if S3 reports any file it could not delete.
- `ALLOW_EMPTY_TYPE_IDS` lists object types that can load as empty. The list is empty today.
- The run stops if a tag that the filter needs is missing. The tags are confidentiality, parent link and child list.
- The run stops if a filter tag is on two link fields.
- The run stops if a filter tag is on a field of another object type.
- The run stops if the untagged GRR Request link field (`UNTAGGED_PARENT_LINKS`) is missing.
- The run stops if the API returns a record without the requested object type. The filter reads the type of each record.
- The run stops if the "Confidential" pick-list values are missing.
- All 8 tables load in one transaction. It commits only if each table loads the row count in the extract manifest.
- If a COPY fails or a count differs, the transaction rolls back and all tables keep the previous snapshot.

---

## Module Structure

```
sharkninja/teexma/
|-- __init__.py
|-- _api.py
|-- _constants.py
|-- _extract.py
|-- _snowflake.py
|-- assets/
|   |-- __init__.py
|   |-- teexma_assets.py
|-- definitions.py
|-- sql/
|   |-- begin_transaction.sql
|   |-- copy_into_table.sql
|   |-- create_table.sql
|-- teexma.md
```

---

## API Details

### Authentication

- `POST /TxAuthentication/api/Manual` with a JSON body that has `login` and `password`.
- The query must include `languageCode=EN` and an authorized `returnUrl`. Without `returnUrl`, the login fails with a 400 and a blank error label.
- The response holds a JWT in `response.token`. The token is valid for 1 day. There is no refresh token.
- On a 401 response, the client logs in again and repeats the request. After 2 new logins in one run, the run stops.
- If the login needs MFA (`info2FA` is set), the run stops.

### Pagination

- The API has no pagination. `Objects/read/childrens` returns all objects of a type in one response.
- `Objects/ids/attributes/ids` takes `objectIds` and `attributeIds` as repeated query parameters.
- The server returns 403 with an empty body when the query string is longer than about 2048 characters.
- The client sends 30 objects or fewer for each request. It splits the attribute ids so that each full URL is 2000 characters or fewer.

### Rate Limiting

- The documented limit is 10 login requests per minute. The module logs in one time for each run.
- The documentation gives no limit for the data endpoints.
- On a 429 or 5xx response, a connection error, or a timeout, the client waits `2**attempt` seconds and tries again.
- The client tries each request 5 times at most.
- The client sends at most 3 values requests at the same time. Each thread has its own HTTP session.
- If 2 threads get a 401 at the same time, only one thread logs in again.

### Endpoint Notes

- The client reads business data with GET requests only. Login is the only POST.
- The integration account can change data, but the module does not use write endpoints.
- An association attribute can return the same object and attribute two times. Each copy has part of the linked ids.
- The module combines the linked ids of the two copies into one row.
- The API returns only the records that the integration account can read.
