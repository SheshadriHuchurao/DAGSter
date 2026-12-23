# SEKO

Weekly carrier invoices from SEKO (United States) and North American Freight Group (Canada), read out of a shared mailbox and landed in Snowflake one invoice at a time.

## Overview

Both carriers email a spreadsheet per invoice to a plus-alias on a shared SharkNinja mailbox. A sensor watches that mailbox and requests one run per invoice workbook, including workbooks delivered inside a zip archive. Each run keeps the untouched workbook in S3, parses its shipment rows, and appends them to the carrier's table. Nothing about the mailbox is modified: every call is a read, so the same mailbox can be watched by local, branch and production deployments at once without one hiding mail from another.

The two carriers bill the same SharkNinja account but produce structurally different workbooks, so each has its own table and its own job. Everything that differs between them is data on a `Region` record in `_constants.py`, and one factory builds both chains from it.

### Data Sources

| Pipeline | API Platform | Endpoint | Description |
|----------|-------------|----------|-------------|
| seko | Microsoft Graph | [`GET /users/{id}/messages`](https://learn.microsoft.com/en-us/graph/api/user-list-messages) | Lists mailbox messages, with each message's attachment metadata expanded inline |
| seko | Microsoft Graph | [`GET /users/{id}/messages/{id}/attachments/{id}/$value`](https://learn.microsoft.com/en-us/graph/api/attachment-get) | Streams one attachment's raw bytes |

| Carrier | Region | Workbook | Reads |
|---------|--------|----------|-------|
| SEKO | United States | `.xls` (BIFF8, read with `xlrd`) | `Detail` and `SEKO SUMMARY` sheets |
| NAFF | Canada | `.xlsx` (read with `openpyxl`) | `Invoice Detail` and `NAFF SUMMARY` sheets |

### Source File Cadence

Observed from the messages held in the mailbox, and confirmed by the logistics contact on 16 Sep 2026:

- **United States: weekly, on a Monday.** Invoice numbers are strictly sequential (`SEK20262` through `SEK202637` at time of writing, with no gaps), so a missing week is visible in the numbering alone.
- **Canada: weekly, on a Friday.** A Thursday delivery happens when the sender is away.
- **Backfills arrive as one message.** SEKO delivered eight months of history as a single zip of 29 workbooks; NAFF delivered four months as one message carrying 17 workbooks. Both are one-off responses to a history request rather than a recurring pattern, but the sensor handles either.
- **The same invoice can arrive twice.** Three US invoices were sent on their own and again inside the history zip, under byte-identical file names. The run key is the file name for exactly this reason.
- **A quiet mailbox looks like success.** No mail means the sensor finds nothing and every run is green, so nothing in a run's own result says how long it has been. `invoices_are_arriving` is what carries that: each load records the gap since the one before it, and a load following a longer silence than the carrier's cadence turns the check red.
- **A workbook can arrive again under its original name.** If a carrier re-issues a correction under the file name it already sent, the sensor drops the run key as a repeat and the pre-load guard stops a manual re-run. The `seko_force_reload` run tag exists for exactly that case: set by hand, it tells the load asset to copy the invoice again knowing the table now holds both copies and someone will reconcile them downstream.

This cadence has not yet been verified against the loaded tables, because nothing has been loaded to production. Once it has, re-check with:

```sql
SELECT
    dayname(_loaded_at) AS loaded_on,
    date(_loaded_at) AS loaded_date,
    count(*) AS rows_loaded,
    max(invoice_date) AS newest_invoice,
    datediff('day', max(invoice_date), date(_loaded_at)) AS lag_days
FROM data_lake.seko.seko_us_shipment_invoice
WHERE _loaded_at >= dateadd('week', -4, current_timestamp())
GROUP BY 1, 2
ORDER BY 2 DESC;
```

## Architecture

Both carriers run the same five-asset chain. The chains are independent: one invoice, one run, one region. Each run fetches one workbook, keeps an untouched copy in S3, parses it to a gzipped CSV, stages that, and appends it to the region's table.

The raw workbook is copied to S3 before it is parsed, so a parsing bug found later is still recoverable and the mail is safe to delete once that step is live.

```mermaid
flowchart TB
    mailbox["Shared mailbox (Microsoft Graph, read only)"]
    zip["Zip archive (streamed, members extracted one at a time)"]
    workbook["Invoice workbook on local disk"]
    rawkey["S3: seko-{region}-shipment-invoice-raw/ (untouched workbook)"]
    csvkey["S3: seko-{region}-shipment-invoice/ (gzipped CSV, one object per invoice)"]
    stage["Snowflake stage (one per region)"]
    table["SEKO_{REGION}_SHIPMENT_INVOICE (append, no primary key)"]

    mailbox --> workbook
    mailbox --> zip
    zip --> workbook
    workbook --> rawkey
    workbook --> csvkey
    csvkey --> stage
    stage --> table
```

Load method is append. There is no merge and no primary key: a correction invoice re-bills a shipment already billed on an earlier file, and raw keeps every row exactly as the carrier billed it. dbt de-duplicates downstream.

## Snowflake Tables

Both tables live in the `SEKO` schema, created by the pipeline on first run.

| Table | Purpose | Load Mode |
|-------|---------|-----------|
| `SEKO.SEKO_US_SHIPMENT_INVOICE` | One row per US shipment line billed by SEKO | Append |
| `SEKO.SEKO_CA_SHIPMENT_INVOICE` | One row per Canadian shipment line billed by NAFF | Append |

Schema details:

- Column names are the carrier's own headers reduced to Snowflake identifiers, so the tables stay a faithful landing copy. `Invoice #` becomes `invoice_number`, `Tax %` becomes `tax_percent`, `C-City` becomes `c_city`.
- Amounts are typed (`NUMBER(18,2)`, Canadian tax `NUMBER(18,6)`) rather than left as text, following `create_table_purolator_shipment_invoice.sql`. Postcodes stay `VARCHAR` so leading zeros survive.
- Every row carries `invoice_date` (taken from the summary sheet, since the detail sheet has no date of its own), `_loaded_at`, and `_file_name` naming the invoice it came from.
- **Dates are converted before loading, not handed to Snowflake as written.** The carriers mostly write `YYYY-MM-DD`, but not always: one invoice ships on `19-02-2026` and another is dated `June-19-2026`. Snowflake rejects an entire COPY over one cell it cannot read, so each date column is converted first. A shipment date that is still unreadable becomes NULL and is logged, costing one field rather than the whole invoice; an unreadable manifest date fails the run, because every row takes its invoice date from that one cell. `ship_date` and `del_date` are typed `DATE`, not `TIMESTAMP_NTZ`; the carriers never carry a time component on either.
- **Numeric columns get the same treatment as dates.** A charge can arrive money-formatted (`$1,234.56`) or parenthesised as a credit (`(120.00)`); either would fail the whole COPY untouched. The column set to convert is read straight from the `CREATE TABLE` script (every column declared `NUMBER(...)`), so a newly declared charge type is covered the moment it is added, with nothing else to update. An unreadable cell costs one field, logged, rather than the invoice; `charges_reconcile` is the backstop that turns red if a charge goes missing this way.
- **The two regions are not symmetric.** The US table has no tax columns at all; the carrier bills a single total. The Canadian table has `subtotal`, `tax_code`, `tax_percent` and `tax`, and two `unlabelled_charge_n` columns for charges NAFF ships with an empty header cell.
- **An undeclared header can map onto an existing column.**
  - The COPY drops a header that the table does not declare.
  - `Region.header_aliases` in `_constants.py` maps one onto a column. Example: `Beyond Delivery/Pickup` loads into `beyond_delivery`.
  - NAFF has not confirmed this mapping.
  - `columns_are_declared` lists the unmapped headers. `charges_reconcile` shows the charge difference that they cause.
- **Reference columns are cross-named between regions.** The carrier tracking number is `seko_reference` in the US table and `shipper_reference` in the Canadian one, while the US table's own `shipper_reference` holds the customer order number. Joining the two tables on matching column names returns nothing; join US `seko_reference` to Canada `shipper_reference`.

## Jobs and Schedules

There is no schedule. The mailbox sensor starts the two ingestion jobs.

A person starts `seko_table_rebuild` when a table definition changes (see Operational Notes).

| Job | Assets | Trigger |
|-----|--------|---------|
| `seko_us_shipment_invoice` | The five US assets | `seko_invoice_sensor` |
| `seko_ca_shipment_invoice` | The five Canadian assets | `seko_invoice_sensor` |
| `seko_table_rebuild` | None: one op, `rebuild_snowflake_table` | A person launches it. It has no sensor or schedule. |

| Sensor | Interval | Description |
|--------|----------|-------------|
| `seko_invoice_sensor` | 300s | Requests one run per invoice attached to qualifying mail, including workbooks inside a zip |

The sensor keeps a cursor holding the newest `receivedDateTime` it has processed, so a tick reads only mail that has arrived since the last one. The bound is inclusive, which means the newest message is listed again on the following tick and its invoices requested a second time; Dagster drops a run key it has already run, and an exclusive bound could lose an invoice that arrived in the same second as the one that set the cursor.

An invoice's identity — its run key and the `_file_name` its rows carry — includes a short digest of the name the carrier sent, so two names that reduce alike stay distinct. That identity changed shape during development: a table already holding rows under the older form will not match them, so the pre-load guard sees the invoice as new and loads it again under the new name, and `no_repeated_file_rows` reads the two as different invoices rather than a repeat. Production is unaffected, its table being created by the first run; a pre-existing dev or branch table needs its rows cleared if it is reloaded.

The cursor is stored as JSON, `{"since": ..., "held": {...}, "skipped": [...], "expanded": [...]}`, not a bare timestamp. Every one of those is keyed on an **archive attachment identifier**, not a message, so a corrupt archive never costs a readable workbook sitting beside it on the same mail. `held` counts consecutive failed ticks per attachment, so an archive that has spent its budget cannot rob the next one to fail of its own. `skipped` names the attachments already given up on. `expanded` names the archives already opened on a message sitting exactly on `since`: the bound is inclusive, so that message is listed again every tick, and without this its archive would be downloaded and opened again each time — for the fifteen-megabyte history archive, every five minutes until newer mail arrived. A bare-timestamp cursor written before any of this still reads back fine, with all three empty.

If an archive can't be opened, the cursor holds at that attachment for up to `MAX_ARCHIVE_RETRY_TICKS` (3) ticks so a transient Graph failure has time to clear. After that the sensor logs loudly and gives up — but it records the attachment in `skipped` rather than simply releasing the cursor. The Graph bound is inclusive by design, so a released cursor sitting on the corrupt archive would list it again, expand it again, and restart the count for ever. A named attachment is left unexpanded instead, the cursor moves past it as later mail arrives, and any readable workbook on the same message is still requested. Nothing in that archive is ingested automatically from then on; it needs a person. The list is kept whole rather than capped: dropping an abandonment still sitting at the inclusive boundary would have that archive offered again, retried to exhaustion, and displace another, so some unreadable attachment would always be holding the cursor there.

Each run is tagged `seko_invoice` so the deployment can cap concurrency if a large delivery ever warrants it. Dagster queues runs beyond the deployment's own concurrency limit rather than failing them.

**Every path is derived from the run, never handed between assets.** `workbook_path_for` and `gzipped_path_for` both return a path under `scratch_dir(run_id)`, and each asset calls them rather than taking a path as an input. This is not a style choice. Dagster stores a value passed from one asset to another under the receiving asset's own key, and these assets carry no partition, so every run of a job writes that single key: the last writer wins and the others read a path belonging to a run that is not theirs. The first production tick requested sixty invoices, forty of which ran at once, and forty-eight failed exactly that way -- each looking in another run's scratch directory for another invoice's workbook. A run id is unique, so deriving the path makes the collision impossible rather than unlikely. `tests/unit/seko/test_concurrency.py` holds the property by putting two runs' files on disk at once and checking each asset reaches for its own; every other test in the suite runs one invoice at a time, which is why nothing caught this before production did.

**The chain hands files over on local disk, so a run's steps share one machine.** That is true under Dagster's default executor, which runs steps as subprocesses; no executor is configured for these jobs. It is the assumption the whole chain rests on, and configuring a step-isolating executor would break it -- the files would have to travel through S3 instead. Each reader checks the file is there and fails naming that assumption, so the change announces itself rather than surfacing as a bare `FileNotFoundError`.

Every run also carries `dagster/max_retries` and `dagster/retry_strategy: ALL_STEPS`. `FROM_FAILURE` would not work here and the reason is worth stating, because it looks like the safer option: a retry is a **new run with a new run id**, so it gets its own empty working directory. `FROM_FAILURE` resumes at the step that failed and treats the earlier ones as done, so nothing would ever fetch the workbook into the retry's directory and the resumed step would look into an empty folder. `ALL_STEPS` re-fetches, which costs one small download and is what lets a retry succeed at all; the pre-load guard stops a COPY that already committed from repeating.

**Working directories are swept, not deleted in place.** A run does not remove its own `tmp_seko/<run_id>/`: the asset checks read the gzipped CSV back and their order against the table asset is not guaranteed, so a run tidying up after itself could take a file from a check still reading it. Instead each run sweeps away directories older than `SCRATCH_RETENTION_SECONDS` (24h) on its way in, which cannot race anything because a run lasts minutes. In production the container is discarded at the end of a run anyway; the sweep is what stops a long-lived worker or a local `dagster dev` accumulating them.

### Asset Checks

All six are non-blocking. A carrier billing a charge type nobody has seen before is routine rather than a defect, and refusing the invoice would keep real freight spend out of Snowflake while somebody worked out what changed.

| Check | Asset | Severity | Reports |
|-------|-------|----------|---------|
| `charges_reconcile` | `..._gzipped` | WARN | A row whose charge columns do not sum to its subtotal (Canada) or total (US) |
| `total_charge_present` | `..._gzipped` | ERROR | A shipment row with no total charge, or an invoice that yielded no rows at all |
| `columns_are_declared` | `..._gzipped` | WARN | A column on the invoice that the table does not declare |
| `invoices_are_arriving` | `..._snowflake_table` | ERROR | A gap of more than 10 days since the previous load |
| `no_repeated_file_rows` | `..._snowflake_table` | WARN | One invoice file's rows loaded more than once |
| `table_matches_declaration` | `..._snowflake_table` | ERROR | The table Snowflake holds differs from the columns the CREATE TABLE script declares |

`charges_reconcile` is the one that catches an unknown charge type without knowing the charge list in advance. It sums only the charge columns the **table** declares, not the ones the invoice happens to carry: a charge type the carrier has just introduced is therefore left out of the sum, the row stops adding up, and the check turns red. Summing the invoice's own columns instead would reconcile that row exactly and pass, while the loader silently dropped the new column and its money on the way into Snowflake. Its tolerance is one dollar, chosen because the largest discrepancy across every invoice held is 29 cents (a carrier's own arithmetic) and the smallest charge ever carried in an unlabelled column is 75 dollars.

The US table declares charges that the carrier has not billed yet. SEKO gave the full charge list and the header spellings.

The COPY drops any charge that the table does not declare. A declared charge stays NULL until the carrier bills it.

To add a column later, rebuild the table with the `seko_table_rebuild` job. `ALTER TABLE` adds the column after the audit columns.

The COPY sends the audit values last. A column added after them takes the file name, and the audit values shift one place.

SEKO's newer invoices carry `2Man`, `BeyondTier2` to `BeyondTier8`, `Attempt`, `Repackaging`, `Special` and `FieldDestroy`.

The table declares them under the names that their headers normalise to, for example `_2man` and `beyondtier5`.

The table does not map them onto the older tier columns. A tier here covers delivery and pickup together.

We do not know if `special` and `fielddestroy` equal `special_delivery` and `field_destroy`. The modelling layer groups them.

The table declares `beyondtier1` before any invoice uses it.

`columns_are_declared` reads the column list from the `CREATE TABLE` script. The check and the declaration cannot drift apart.

The declaration and the live table can differ. `CREATE TABLE IF NOT EXISTS` does nothing to a table that exists, until `seko_table_rebuild` runs.

`table_matches_declaration` finds this gap. It asks Snowflake, not the script.

`invoices_are_arriving` measures the gap since the previous load -- the one before this run's, not this run's own -- using the table's own `_loaded_at`, not `information_schema.copy_history`. Two things forced that: the check runs on the table asset, after this run's own COPY has already committed, so comparing against the newest `_loaded_at` would measure now against now and pass every time; and `copy_history` only retains 14 days, which runs out exactly when a long silence is the thing worth reporting. A first-ever load has no previous load to compare against, so `max()` over no rows returns NULL and the check reads that as healthy rather than red.

`no_repeated_file_rows` counts distinct `_loaded_at` values scoped to the file just loaded, not `count(*)` against `count(DISTINCT key)` over the whole table. A multi-piece shipment legitimately bills one tracking number across several lines, so the old form flagged a correct invoice and never cleared; and scanning the whole append-only table on every load got more expensive with every invoice landed. Scoping to `_file_name` fixes both.

## Module Structure

```
sharkninja/seko/
|-- __init__.py
|-- _constants.py                Region records, mailbox and account constants, thresholds
|-- definitions.py               Jobs, the sensor, resources, check registration
|-- email.py                     Read-only Microsoft Graph mail resource
|-- seko.md
|-- assets/
|   |-- __init__.py
|   |-- _common.py               The asset factory, run keys, S3 partition paths
|   |-- _checks.py               The six checks, built per region
|   |-- _parsing.py              Workbook parsing rules, pure functions
|   |-- _rebuild.py              Rebuilding a table whose definition changed, over a cursor
|   |-- table_rebuild.py         The manual op and job that run the rebuild
|   |-- us_shipment_invoice.py   The US chain, built from the factory
|   |-- ca_shipment_invoice.py   The Canadian chain, built from the factory
|-- sql/
|   |-- create_table_seko_us_shipment_invoice.sql
|   |-- create_table_seko_ca_shipment_invoice.sql
|   |-- days_since_last_load.sql
|   |-- duplicate_invoice_rows.sql
|   |-- loaded_row_count.sql
|   |-- table_columns.sql
|   |-- table_properties.sql
|   |-- table_tags.sql
|   |-- table_exists.sql
|   |-- tables_like.sql
|   |-- column_order.sql
|   |-- invoices_short_in_new_table.sql
```

## API Details

### Environment variables

All four must be provisioned in every environment the module runs in. None
has a default, and none is declared in `.env_example`, which carries only
platform-wide settings.

| Variable | What it is |
|---|---|
| `SEKO_GRAPH_TENANT_ID` | Entra tenant the app registration lives in |
| `SEKO_GRAPH_CLIENT_ID` | The app registration |
| `SEKO_GRAPH_CLIENT_SECRET` | Its secret |
| `SEKO_ACCOUNT_NUMBER` | The carrier account the invoices must bill |

`SEKO_ACCOUNT_NUMBER` is the one easily missed, because the other three are
obviously credentials and this one reads like a constant. It is not
committed: SEKO bills a second company from the same address and has sent
that company's invoices to our alias, so the number is what separates their
invoices from ours, and every workbook is checked against it before anything
is stored. Unset, the run fails naming the variable rather than storing an
invoice it cannot vouch for.

### Authentication

Client credentials against the Entra tenant, exchanged for a bearer token when the resource is set up. The app registration is separate from the one `common/share_point.py` uses, and is scoped by Exchange RBAC to this single mailbox so it cannot read any other. The `Mail.Read` application permission is sufficient; nothing here writes.

A rejected token exchange raises without surfacing the response body, because a failed token response can quote the request back and the secret with it.

### Pagination

The message listing follows `@odata.nextLink` until it is absent. Page size is 50, within the 1 to 1000 range the endpoint accepts. The whole mailbox since the cursor is read in one tick, typically one or two calls.

### Rate Limiting

Requests are retried on `429` and any `5xx`, up to five attempts, honouring a numeric `Retry-After` header and otherwise backing off as `2 ** attempt`. `401` and `403` are never retried: those mean the app registration or its mailbox scope is wrong, and retrying would bury that behind a timeout. Every request carries an explicit timeout, since a hung request would otherwise stall a run indefinitely.

A single `requests.Session` is reused so that connections are pooled. Measured against this mailbox, reusing the connection is worth roughly seven times the cost of not doing so.

### Endpoint quirks

- **The nested `$select` on `$expand` is load-bearing.** Attachment metadata is expanded into the message listing so that one call returns both. Without `$expand=attachments($select=...)`, Graph also returns every attachment's `contentBytes`: the one message holding the history archive answers in 20 MB rather than 1.3 KB, on every tick.
- **A property in `$orderby` must also appear in `$filter`.** The endpoint returns `InefficientFilter` otherwise. Both use `receivedDateTime` here, which satisfies it.
- **Identifiers have to be asked for as immutable.** Graph's default message identifier is folder-scoped and is reassigned when a message moves, which would strand a run that was requested before the move and fetches its attachment after it. The client sends `Prefer: IdType="ImmutableId"` on every call, so the identifiers it hands out survive a mailbox rule or a person moving the mail, and a queued run stays fetchable.
- **Archives have to be opened to be listed.** A zip's members are only knowable by fetching it, which is why the cursor matters: that happens once per deployment rather than once per tick.

## Operational Notes

- **Another company's invoices reach this alias.** SEKO also bills Shevick Sales Corp and has twice sent that company's invoices here, from the same address, to the same alias, in the same batch as ours, in a workbook structurally identical to ours. The sensor skips them by file name, matched on a word boundary (`-sha(?![a-z0-9])`) rather than the literal marker with a trailing space: a literal match would have let an invoice through unskipped the moment the carrier separated the marker with an underscore or dot instead of a space (`-SHA_2026.xls`, `-SHA.xls`). Every workbook's account number is also checked on its summary sheet before anything else happens to it — before the raw copy reaches S3, not merely before parsing, so another company's customer names and addresses are never written to our bucket at all. The account we bill under is read from the environment rather than committed. The account number is the authority; the name check only avoids starting work that could not succeed.
- **An invoice has one identity, however it arrived.** Three invoices were delivered both on their own and inside the history archive. `_file_name` is derived from the bare file name, reduced to the characters a name needs, so both deliveries reduce to one value. That is what lets the pre-load guard recognise an invoice that already landed, and it is also what keeps a carrier-chosen name out of the Snowflake statement it is interpolated into. The run tag carrying that name (`seko_invoice_name`) is required, not defaulted: a run launched without it would otherwise write rows under a name neither the guard nor the duplicate check could match, and a later correct run would load the invoice a second time without anything noticing.
- **Re-running a loaded invoice is safe.** Before copying, the load asset counts the rows the table already holds for that `_file_name`. If there are any it logs a warning and skips the COPY, so a manual re-materialisation of an invoice that already landed cannot double it. `no_repeated_file_rows` remains as a backstop. Setting the `seko_force_reload` run tag deliberately bypasses this guard, for the one case nothing else covers: a carrier re-issuing a correction under the exact file name it used before.
- **Recovering a bad load.**
  - Deleting the rows of an invoice clears the pre-load guard. The COPY has no FORCE, so Snowflake skips a file already in the load history.
  - A parsing fix gives new bytes, which load. Unchanged output needs a table with an empty load history, which `seko_table_rebuild` gives.
  - The raw S3 prefix keeps the original workbook, but nothing reads it back. The job re-fetches from the mailbox, so the mail must still exist.
- **A run that failed has already consumed its run key**, so the sensor will not recreate it. Run-level retries cover the transient cases; beyond that the run is red in Dagster and needs a person.
- **Known carrier data defects**, which are the source's own and not a bug here: Canadian invoice `00194490` totals $1,122.94 across its line items while its own summary says $1,129.66, and `00203673` carries a 29 cent discrepancy on one row. Canadian dates are less reliable than US ones: `00195247` bills a delivery on `06-31-2026`, a day that does not exist, which loads as NULL; `00193981` writes three of its five shipment dates year-day-month, so they read as later than the invoice that bills them; and eleven rows across six invoices record a delivery earlier than the shipment. US dates show none of this across all 2,414 rows.
- **Nothing from either carrier is treated as trusted input.** Row contents are never logged, because these invoices carry consignee names and home addresses.
- **Adding a charge column means a rebuild, not `ALTER TABLE`.**
  - The loader writes `_loaded_at` and `_file_name` last, so they must stay the last two columns.
  - `ALTER TABLE ADD COLUMN` adds the column after them. The next COPY then puts the audit values and the new charge one place off.
  - This blinds the pre-load guard and `no_repeated_file_rows`. `table_matches_declaration` stays green.
  - Use the manual `seko_table_rebuild` job instead.
  - The fault is in `common/snowflake.py` and is older than this module. A separate ticket covers it.
  - **What it does:**
    - The job builds `<table>_build_<timestamp>` from the current definition.
    - It copies the rows by column name. It stops if the counts differ.
    - It swaps the new table in. It renames the old table `<table>_mig_<timestamp>` as the backup.
    - It does nothing if the table already matches, so a second run is safe.
  - **What it compares:** column names and order only. The job does not see a change of type, precision, nullability or default. The log says so.
  - **What it carries over:**
    - The table-level tags that a person set. It skips column tags, propagated tags, and extra values of a multi-value tag.
    - The role grants, with grant option. It never copies ownership.
    - It revokes a grant that only the new table has, and a grant option that the old grant lacks. No role gains access.
    - It stops if a revoke did not take effect. A grant from outside the active role's hierarchy needs MANAGE GRANTS.
    - It refuses to start if the old table has a comment, a clustering key, transient storage, or a grant to a share or database role.
    - The swap would lose these. The prod SEKO tables have none of them, no column tags and no masking policies (checked 8 Oct).
  - **Marker:**
    - The job creates the new table with a comment that names itself. It clears the comment when the table is live.
    - After a crash, a `_build_` table with the comment is a partial build. The next run lists it as unfinished, never as a backup.
    - `drop_backup` can drop a partial build.
    - A `_build_` table without the comment is the old table, caught between the swap and the rename.
    - The next run renames it to its `_mig_` name first. It refuses to drop it as a build.
  - **Run config:** `{"ops": {"rebuild_snowflake_table": {"config": {"region": "us"}}}}`
    - Optional `"delete_invoices": ["<_file_name>"]` leaves those invoices out of the new table. A re-run then loads them again.
    - Only a rebuild gives the empty load history that this needs, or the job refuses. Every name must match rows.
    - The deletes run on the new table before the swap. A failure drops only the new table, and the backup keeps the rows.
    - Optional `"drop_backup": "<table>_mig_<timestamp>"` drops one backup. Without it, nothing is dropped.
  - **When to run it:** Run the job alone, when no invoice is due.
    - Nothing stops two runs at the same time.
    - A load between the copy and the swap is reported, not copied.
- **An unnamed charge column is identified by position, not by name.** NAFF ship charge columns with blank headers, which land as `unlabelled_charge_1` and `_2`, numbered by where they fall among the blank ones in that workbook. If a spacer column is simply absent one week the numbering shifts, and a charge lands in the column that held a different charge the week before. Every check stays green, because the invoice still totals correctly. Anything downstream that reads these two columns should treat them as "some charge NAFF did not name" rather than as a stable charge type.

### What to watch while the pipeline settles

Everything below is at INFO unless noted, so a run and a tick each tell their own story without turning on debug logging.

| Signal | Where | What it means |
|---|---|---|
| `Tick starting from ...; N archive(s) held, N given up on` | sensor | The cursor as the tick found it. A `held` count that climbs across ticks is an archive failing repeatedly; a `skipped` count that is not zero is an archive abandoned and needing a person. |
| `Cursor detail -- held: ...; skipped: ...` | sensor | Only printed when either is non-empty, and names the attachments. |
| `Tick finished in N.Ns` | sensor | WARNs past `TICK_DURATION_WARNING_SECONDS` (30s). The daemon abandons an evaluation at 60s, and an abandoned tick writes no cursor, so the next repeats the same work. Measured at 23s on a cold start against the real mailbox. |
| `Senders in the mailbox that are not a carrier` | sensor | Every address seen that did not match, with counts. This is the thread to pull when an invoice never arrives: a carrier changing the address it posts to looks, from inside, exactly like a quiet mailbox. |
| `Not a carrier invoice: ...` | sensor, DEBUG | The same thing per message, with subject and timestamp. |
| `Archive %r on message %s could not be read` | sensor, WARN | The archive is being counted against `MAX_ARCHIVE_RETRY_TICKS` rather than taking the tick down with it. The reason and exception type are named. |
| `Parsed N shipment row(s) from ..., total charge N` | run | The invoice's billed total, straight from the workbook. SEKO write that figure into the file name, so the two can be compared without opening Snowflake. |
| `Dropped N unreadable ... value(s)` | run, WARN | A cell the carrier wrote that is not a number or not a date. The field is nulled, the row still loads, and `charges_reconcile` reports the shortfall. |
| `Skipping the load: ... already holds N row(s)` | run, WARN | The idempotency guard. Expected on a re-materialisation; unexpected on a first run. |
| `Loaded N row(s) from ... into ...` | run | The count the COPY actually moved, measured across it rather than read as a total. |

Row contents are never logged: these invoices carry consignee names and home addresses. Counts, file names, column names and totals are, because none of those identify a person.

`table_matches_declaration` exists because the table is created with `CREATE TABLE IF NOT EXISTS`, so adding a column to the script does nothing to a table that already exists. The COPY maps the CSV's header onto the columns Snowflake really has. A charge column added to the script but never migrated would therefore be read from the invoice, declared by the contract, counted by `charges_reconcile` — and then dropped on the way in, with every other check still green. Only the live schema can tell that apart, so this one asks Snowflake rather than the script.
