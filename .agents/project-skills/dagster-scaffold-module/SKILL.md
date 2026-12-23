---
name: dagster-scaffold-module
description: Scaffold a new Dagster pipeline module under sharkninja/ from one of the proven source templates (HTTP API, SFTP/S3 file drop, Snowflake-to-destination export, or GraphQL API). Use when the user asks to "scaffold a new dagster module", "create a new pipeline for <source>", "start a new module that pulls from <X>", or "bootstrap a dagster source". Interactively gathers source, cadence, destination, and env-var names, then writes the module directory matching house conventions. Never collects or stores secret values - env var NAMES only.
model: opus
---

# Dagster Module Scaffold

Generate a new Dagster pipeline module under `sharkninja/<module>/`, pre-wired to one of the four source templates already proven in this codebase. The skill gathers requirements interactively, writes the directory, and tells the user how to register and document it.

This skill writes runnable scaffolding (constants, assets, definitions, SQL). It does not invent business logic - it leaves clearly-marked `TODO` markers where the source's real schema, query, or parsing must be filled in.

## When to use this Skill

User says any of (or similar):

- "Scaffold a new Dagster module for `<source>`."
- "Create a new pipeline that pulls from the `<X>` API."
- "Start a new SFTP-drop module called `<name>`."
- "Bootstrap a Snowflake-to-S3 export module."
- "Set up a new module like `verint` but for `<other vendor>`."

### Sample prompts

Any of these should invoke this skill. Infer the template from the source; the user will not name it.

- "Create a pipeline that pulls from the GFK API." (template A)
- "Load files from S3 into Snowflake." (template B)
- "Export a Snowflake table to S3 daily." (template C)
- "Set up a GraphQL pipeline for the Acme API." (template D)
- "Scaffold a new Dagster module for Acme."

If the user only wants documentation for an existing module, use `dagster-module-docs` instead. If they want the bare Dagster scaffold with no source wiring, point them at `sharkninja/bootstrap_project/` (the existing copy-me template) - this skill is for source-shaped scaffolds.

## The four templates

Every documented module in this repo falls into one of four shapes. Pick the one that matches the user's source. The exemplar modules are the ground truth - when in doubt, read the exemplar before writing.

| Template | Use when the source is | Exemplars | Scaffold file |
|-----------|------------------------|-----------|---------------|
| **A. HTTP API** | An external REST/HTTP API you pull from on demand (paginated, auth by header) | `claude_analytics`, `gfk`, `zoom` | [templates/template_http_api.md](templates/template_http_api.md) |
| **B. File drop (SFTP / S3)** | A partner/vendor that drops files (CSV/XLSX) into SFTP or an S3 landing bucket | `verint`, `manning_gottlieb_extension`, `migrated_new_horizon_monthly` | [templates/template_file_drop.md](templates/template_file_drop.md) |
| **C. Snowflake export** | Snowflake is the SOURCE; you push a query result out to S3 / SharePoint / SFTP | `kyra`, `sharepoint_export`, `omd_export` | [templates/template_snowflake_export.md](templates/template_snowflake_export.md) (S3, SharePoint); [templates/template_sftp_export.md](templates/template_sftp_export.md) (SFTP) |
| **D. GraphQL API** | An external API with one GraphQL endpoint. You POST a query document, then page through a connection or download a result. | `apac_supply_chain` (Lightsource), `amzn_sp` (Data Kiosk) | [templates/template_graphql_api.md](templates/template_graphql_api.md) |

Use Template D only for a real GraphQL API: one endpoint, with a `query { ... }` document in the POST body.

Microsoft Graph (`seko`, `vendor_email`) and SharePoint (`dtc_pricing`, `sharepoint_export`) are REST/OData APIs. They are not GraphQL.

For inbound Microsoft Graph, use Template A. For a SharePoint export, use Template C.

Before you change a Template D default, read "Why this architecture" in its template file. It also tells when to use each variant.

For Template C, default to the existing component: `SnowflakeToS3ExportComponent` for S3 (see template_snowflake_export.md) or `SftpExportComponent` for SFTP (see template_sftp_export.md), wired via a `defs.yaml` - see the "Prefer an existing component" section below. The S3 template also covers the hand-written fallback for cases a component cannot express.

Ingestion templates (A, B, D) land data IN Snowflake. The export template (C) reads FROM Snowflake and writes OUT to S3/SharePoint/SFTP. If a module does both (pull then push), scaffold the dominant inbound shape and add the outbound step as a final asset.

## Prefer an existing component before hand-writing

Do not hand-write a module when a reusable component already covers the shape. Check `sharkninja/components/` (and run `uv run dg list components` to see registered types) before scaffolding. As of writing the repo ships:

- `SnowflakeToS3ExportComponent` - Snowflake query results to S3 (`stream` or server-side `copy_into` mode). This is the preferred implementation of Template C; declare it as a `defs.yaml` under `sharkninja/defs/<module>/` and it auto-loads via `dagster.load_from_defs_folder`. See the component's README in `sharkninja/components/README.md`.
- `SftpExportComponent` - Snowflake query results out to an SFTP destination (the outbound SFTP variant of Template C). Not to be confused with Template B, which is INBOUND file ingestion.
- `CustomDltZoomComponent` - Zoom-specific DLT loader; not reusable for other sources.

Only fall back to a hand-written asset when the source genuinely needs logic the component does not provide (e.g. kyra needs an execution-date filename, so it uses a custom op rather than `SnowflakeToS3ExportComponent`). When you do, say why in a comment, matching how kyra is documented.

## Reuse `sharkninja/common` before recreating

If a pattern or utility already exists in `sharkninja/common`, use it. Do not recreate a Snowflake connection, stage/COPY helper, SFTP client, S3 path builder, timestamp helper, or partition definition that common already provides - duplicating common-module code is a review-checklist violation. Before hand-writing helper logic, grep `sharkninja/common/` for it. The high-value ones:

- `sharkninja.common.snowflake` - the canonical way to talk to Snowflake; do not open a raw `snowflake.connector` connection or hand-write `CREATE STAGE` / `COPY INTO` strings. Two classes:
  - **`Client`** is concrete. Use it for standard loads.
    - Construct it with `Client(logger, s3_resource, data_set_def, connection)`.
    - Schema methods: `create_table_declare_schema`, `create_table_infer_schema`.
    - Load methods: `copy_file_into_table`, `copy_partitions_into_table`, `merge_partitions_into_table`.
    - `copy_into_table_loaded_time` populates `_loaded_at`.
    - Use `truncate_table` to clear a table.
    - Examples: `plm`, `dtc_pricing`, `apac_supply_chain`.
  - **`BaseClient`** is abstract (`abc.ABC`) and provides only `create_and_set_schema`, `create_stage`, `execute_domain_script`. Subclass it ONLY when you need custom domain SQL scripts (`claude_analytics`, `migrated_new_horizon_monthly`); a `BaseClient` subclass does NOT inherit `copy_into_table_loaded_time` or the other COPY helpers - those are on `Client`.
- **S3 access** - any module that touches S3 should request the `new_s3_resource` Dagster resource (registered in `sharkninja/common/definitions.py`) as an asset/op parameter, as `verint` does. Do NOT build a raw `boto3` client or instantiate a fresh `S3Resource`; `new_s3_resource` is preferred, with legacy `s3_resource` only for older pipelines. It is configured from env var NAMES (never literals): `DAGSTER_AWS_BUCKET` (the target bucket), `DAGSTER_AWS_ACCESS_KEY_ID`, and `DAGSTER_AWS_SECRET_ACCESS_KEY`, region `us-east-1`. Reference the bucket via `EnvVar("DAGSTER_AWS_BUCKET")` rather than the `NEW_AWS_BUCKET` constant, and read credentials off the injected resource (`new_s3_resource.aws_access_key_id` / `.aws_secret_access_key`).
- `sharkninja.common.constants` - shared bucket names (`BUCKET`, `NEW_AWS_BUCKET`, `SFTP_S3_BUCKET`) and compute-kind strings (`S3`, `SNOWFLAKE`, `SFTP`).
- `sharkninja.common.env_id` - environment detection, env-scoped S3 path (`env_id.path`), and `env_id.default_schedule_status` (always use this for schedule `default_status`).
- `sharkninja.common.sftp`, `sharkninja.common.share_point` - SFTP and SharePoint clients.
- `sharkninja.common.timestamp_utils`, `sharkninja.common.partition_utils`, `sharkninja.common.utils` - timestamps, partitions, and shared helpers (e.g. `utils.quote_snowflake_identifier()`, `utils.AssetLoader`).
- **Asset jobs:** define jobs with `sharkninja.common.utils.define_asset_job(domain_name, job_name_end, assets)`, NOT `dagster.define_asset_job`. The common helper produces the standard domain-prefixed job name (`f"{domain}_{job_name_end}"`) and a `domain` tag. This needs a `DOMAIN: Final = division.DomainName("<module>")` constant in `_constants.py` (with `GROUP_NAME = str(DOMAIN)`), as `kyra` does. Note the helper takes the assets list, not a string selection.

### Always populate `_loaded_at` via the common utility

Every Snowflake table this project writes must carry a `_loaded_at TIMESTAMP_TZ NOT NULL` ingest-audit column (an AGENTS.md rule). Do not hand-roll this. Use the common loader that sets it: `sharkninja.common.snowflake.Client(logger, s3_resource, data_set_def, connection).copy_into_table_loaded_time()` populates `_loaded_at` with the load time during the COPY. Note this method is on the concrete `Client`, NOT on the abstract `BaseClient`. When you scaffold an ingestion asset (Template A or B), route the Snowflake load through `Client` so the table gets `_loaded_at` for free, and include the `_loaded_at TIMESTAMP_TZ NOT NULL` column in the table DDL. A scaffolded module that writes to Snowflake without `_loaded_at` is incomplete - flag it as a `TODO` if you cannot wire the column.

Exception: `copy_into_table_loaded_time` accepts only an unpartitioned data set. A per-day reload (Template D, `claude_analytics`) cannot use it.

For a per-day reload, subclass `BaseClient`. Set `_loaded_at = CURRENT_TIMESTAMP()` in the domain COPY script.

Table DDL must be idempotent (AGENTS.md): use `CREATE TABLE IF NOT EXISTS`, never `CREATE OR REPLACE TABLE`. Editing a create script does not migrate an existing table - schema changes require a separate `ALTER TABLE` migration. For a full-replace load, `TRUNCATE` the table before `COPY INTO` rather than dropping it. `verint` predates this rule and uses `CREATE OR REPLACE`; do not copy that pattern into new modules.

## Consult the dagster-expert skill for Dagster concepts

This repo mandates the `dagster-expert` skill for anything Dagster-specific. Before writing partition definitions, sensors, schedules, automation conditions, asset selection, or component YAML, read the relevant `dagster-expert` reference rather than guessing the API. `dg scaffold defs <type> <path>` is the canonical way to add a definition to the `defs/` folder; prefer it over hand-creating files when scaffolding into the components/`defs.yaml` convention.

## CRITICAL: secret handling

Organization policy classifies passwords, API keys, and encryption keys as **prohibited inputs**. This skill must:

- **Only ever ask for the env var NAME** that will hold a credential (e.g. `GFK_API_KEY`, `SNOWFLAKE_DATABASE`). Never ask the user to paste, type, or confirm an actual key, token, password, or secret value.
- **Never write a secret value** into any generated file. Credentials are referenced at runtime via `EnvVar("NAME").get_value()` or a Dagster resource - the literal value never appears in source.
- **Never echo, log, or print any secret or credential env var value (API keys, tokens, passwords, AWS keys/secrets) - strictly enforced, no exceptions.** This applies to BOTH:
  - **The skill's own execution:** never run `echo $VAR`, `env`, `printenv`, `cat .env`, `set`, or any command that would surface a credential value (including in loader warnings/tracebacks - if one appears, do not repeat it back).
  - **The code you generate:** generated assets/ops/resources must never log, print, or otherwise emit a credential value. Never write `context.log.info(EnvVar("SOME_KEY").get_value())` for a secret, never f-string a key/token/password into a log line, never log AWS keys. Read credentials off the injected resource and pass them only into the connection/auth path, never into a log/print sink. Logging non-secret config (e.g. the `SNOWFLAKE_DATABASE` / schema / warehouse name, as `verint` does) is fine - log derived facts like table name, row counts, and file names freely.
- If the user volunteers an actual secret value anyway, do not store it, do not repeat it back, and do not log it. Tell them to set it in the deployment's secret store / `.env` (not tracked) and proceed using only the variable name.

## Workflow

### 0. Bootstrap environment

Before any scaffolding, ensure the Python environment is ready:

1. Check if `.venv/` exists in the repo root.
2. If it exists, activate it: `source .venv/bin/activate`
3. If it does NOT exist:
   - Create: `python -m venv .venv`
   - Activate: `source .venv/bin/activate`
   - Install: `pip install --timeout 1200 -e ".[dev]"`
   - This can take 5-15 minutes due to large dependency trees. Do NOT cancel.
4. Confirm `dagster --version` runs successfully before proceeding.

**If installation fails** (network timeout, dependency conflict): retry once with `pip install --timeout 1200 -e ".[dev]"`. If it fails again, stop and present the error to the user because the environment is broken and scaffolding cannot be validated.

### 1. Gather requirements (interactive)

Use the `AskUserQuestion` tool to collect the inputs below. Group them so the user answers in as few rounds as possible. Infer sensible defaults from the exemplar and state them rather than asking when the answer is conventional (e.g. timezone defaults to `America/New_York`).

Always ask:

- **Vendor / source name** - the real source this module ingests from (e.g. `verint`, `gfk`, `kyra`). This is the basis of the module name; do not invent a generic placeholder when a vendor name is available.
- **Module name** - snake_case directory name under `sharkninja/`, built from the vendor/source name (e.g. `<vendor>_s3_file_load`, `<vendor>_api`). Confirm the derived name with the user and validate it does not already exist. Only fall back to a generic name if the user explicitly has no vendor name.
- **Template** - A / B / C / D (offer the table above as options with the exemplars as descriptions).
- **Snowflake schema / dataset** - the destination (A, B, D) or source (C) schema. Defaults to the module name uppercased for ingestion.
- **Warehouse env var name** - the NAME of the env var holding the Snowflake warehouse for the module's `USE WAREHOUSE` statement. Do NOT hardcode a warehouse literal (e.g. `DATA_ENG_LARGE`) in generated code. Default to `SNOWFLAKE_WAREHOUSE` (the name the file-drop exemplars use and the most common across the repo); read it at runtime via `EnvVar("SNOWFLAKE_WAREHOUSE").get_value()`, exactly as the module reads `SNOWFLAKE_DATABASE`. State the default back to the user rather than asking when conventional.
- **Destination table name** - the table the data lands in (ingestion templates A, B). Ask for the real name and write it into `_constants.TABLE_NAME` rather than stubbing a `TODO`. Do not default to anything - require the user to provide the table name. The database is read at runtime from `EnvVar("SNOWFLAKE_DATABASE")`. For export template C the relevant table is the fully-qualified SOURCE table, captured in the template-specific questions below.
- **Cadence** - schedule cron + timezone, OR sensor-driven. For file-drop sources also ask the upstream drop rhythm (which weekdays, expected lag) so it can be captured as a TODO for the docs step. Do not invent a day-of-week mapping.
- **Credential env var name(s)** - the NAME(s) only (see secret handling above). For Snowflake-only modules this is usually just the standard Snowflake resource - no new var.

Template-specific:

- **A (HTTP API):** base URL; each endpoint path; auth header name (e.g. `x-api-key`, `Authorization`); pagination style (page token, page number, offset, or none); rate-limit behavior if known (retry count, `Retry-After` header); partitioned by day? partition start date.
- **B (File drop):** SFTP path OR S3 bucket + prefix; file format (CSV / XLSX) and filename glob; for XLSX the sheet name + header row; sensor (poll interval) or schedule; and the **load pattern** - ASK the user, do not default. Offer:
  - **Full-replace snapshot** - `CREATE TABLE IF NOT EXISTS` then `TRUNCATE` then `COPY INTO`. Use when each drop is a complete snapshot of the whole dataset.
  - **Incremental (DELETE-by-key)** - keep the table persistent, `DELETE` the rows for the incoming key (date/file), then `COPY INTO`. Idempotent per key; mirrors the per-partition approach in the API template (`claude_analytics/sql/delete_by_date.sql`).
  - **Append-with-checkpoint** - append new files only, tracking already-loaded files in a checkpoint table (see `migrated_new_horizon_monthly`). Use for incremental history with no per-key reload.
  - **Upsert (MERGE)** - stage rows then `MERGE` on a business key (update existing, insert new). Use when files carry overlapping/updated records rather than clean snapshots.
  Whichever the user picks, the DDL stays idempotent (`CREATE TABLE IF NOT EXISTS`, never `CREATE OR REPLACE`).
- **D (GraphQL API):** ask the developer the plain-language questions below. Use `AskUserQuestion`, in the rounds shown, with the options shown.

  Rules for these questions:

  - Use the vendor's name in each question, not "the API".
  - Put the recommended option first, with "(Recommended)" at the end of its label.
  - When the developer picks "Not sure", use the recommended option. Tell the developer, and add a `TODO` in the code.
  - Ask for env var NAMES only. Never ask for a key, a password, or a token.
  - After each round, say in one sentence what the answers set.
  - Skip a question that an earlier answer makes not relevant. The table says when.

  **Round 1: what the pipeline does.** Ask these four questions in one call.

  | Question | Options | What the answer sets |
  |----------|---------|----------------------|
  | Will the pipeline only read data from `<vendor>`, or also send changes to `<vendor>`? | Only read (Recommended); Also send changes | "Also send changes": stop. A write to the source is an outbound sync, and this template does not cover it. |
  | Should the pipeline act as different people at your company? | No, one service account (Recommended); Yes, as each user | "Yes": stop. Acting as a person needs approval from the data owner first. |
  | What should each run fetch? | Records for one day (Recommended); The full list each time; Only changes, but `<vendor>` cannot filter by date | Daily mode; snapshot mode; watermark variant. Confirm the watermark choice: it has no per-day backfill. |
  | When the pipeline asks for data, what comes back? | The data (Recommended); A job number to check later; A live stream of text | Sync; the async variant. "A live stream": stop, because the template does not read streams. |

  **Round 2: how the pipeline logs in.** Ask these questions in one call.

  | Question | Options | What the answer sets |
  |----------|---------|----------------------|
  | How does the pipeline log in to `<vendor>`? | One API key; A username and a password; A client ID and a client secret; A refresh token | `static_key`; `token` with grant `password`, `client_credentials` or `refresh_token`. Some vendors issue a refresh token on an API keys page. |
  | Which header holds the API key? (Only for "One API key".) | `Authorization: Bearer <key>` (Recommended); `x-api-key: <key>`; Not sure | `AUTH_HEADER` and `AUTH_PREFIX`. |
  | Must each request also send fixed extra headers, for example `x-api-key` or `clientid`? | No (Recommended); Yes | "Yes": ask for each header name in round 5. These go in `FIXED_HEADER_ENV_VARS`. |
  | How long does a login token last? (Only for a token login.) | The token reply says, in `expires_in` (Recommended); A fixed time; Not sure | "A fixed time": ask the number in round 5, and set `DEFAULT_TOKEN_SECONDS`. |

  **Round 3: how the data comes back.** Ask these questions in one call.

  | Question | Options | What the answer sets |
  |----------|---------|----------------------|
  | How does `<vendor>` give the next page of a long result? | `pageInfo` with `endCursor` (Recommended); A cursor beside the list (`cursor`, `nextToken`); A page number or record count; No pages | `iter_nodes`; `iter_cursor_items`; `iter_items`; `fetch_list`. Other or not sure: read the schema or sample query. |
  | Can `<vendor>` filter by an exact start and end date? (Daily mode only.) | Yes (Recommended); Only fixed ranges, for example "last 30 days"; Not sure | "Only fixed ranges": daily mode cannot work. Use snapshot mode if the full list is small. Otherwise stop. |
  | Does the date filter use the date a record was made, or the date it last changed? (Daily mode only.) | The date it was made (Recommended); The date it last changed | "Last changed": tell the developer that a record can be in two days. The downstream model must keep the latest row. |
  | In which time zone does `<vendor>` start a new day? (Daily mode only.) | UTC (Recommended); America/New_York; Not sure | `TIMEZONE`. |

  **Round 4: limits and permission.** Ask these questions in one call.

  | Question | Options | What the answer sets |
  |----------|---------|----------------------|
  | Does the offset count pages (0, 1, 2) or records (0, 100, 200)? (Only for "A page number or a record count".) | Records (Recommended); Pages; Not sure | `OFFSET_IS_PAGE_INDEX` False or True. |
  | Do you know any `<vendor>` rate limits? | Not known (Recommended); A limit per second or per minute; A daily or monthly quota | Per second or minute: ask the number in round 5, then set `MIN_SECONDS_BETWEEN_REQUESTS`. Quota: add a run budget `TODO`. |
  | Does each request cost money or credits? | No (Recommended); Yes; Not sure | "Yes": ask for the maximum spend per run. Add a run budget `TODO` (see `nubimetrics`). |
  | Has `<vendor>` confirmed in writing that we may store this data in Snowflake? | Yes; No; Not sure | "No" or "Not sure": scaffold the code, but report it as a blocker before production use. |

  **Round 5: names, numbers and links.** Ask these in one plain message, because the answers are free text:

  - The GraphQL endpoint URL. For a token login, the token URL too.
  - The schema file (`.graphql` or introspection JSON), or one sample query that works. See `apac_supply_chain/lightsource_documentation/`.
  - The largest page size that `<vendor>` allows. If not known, use 100 and add a `TODO`.
  - The first date of data to load (daily mode only).
  - For a known rate limit: the number, the time unit, and the source (a docs link or a vendor email). Write the source in the module docs.
  - For "A fixed time" token lifetime: the number of minutes.
  - The env var NAMES. Suggest names from the vendor, for example `<VENDOR>_API_KEY` or `<VENDOR>_CLIENT_SECRET`, and ask the developer to confirm them.
  - For "Yes" to fixed headers: the name of each header, and the env var NAME of its value.

  Get the list path, the field names, and the query's paging and date variable names (for example `$limit`) from the schema or the sample query. Do not invent field names.

  If there is no schema and no sample query, stub `node { id }` with a `TODO`. Tell the developer which names you could not find.

  **After round 5: questions for the vendor.** Make a short list of every "Not sure" answer and every missing number. Write each one as a question that the developer can send to the vendor.
- **C (Snowflake export):** source table/view(s) (fully qualified, e.g. `PROD.DATA_STORE.<TABLE>`); destination (S3 bucket + prefix, or SharePoint site + folder); output format (`csv.gz`, `.xlsx`); schedule or sensor trigger.

### 2. Read the exemplar before writing

Open the matching exemplar module and its template. Mirror its conventions exactly:

- `_constants.py` holds `GROUP_NAME: Final` (and `SCHEMA_NAME`, table/stage names, endpoints, S3 prefixes) as `typing.Final` values.
- Assets are grouped via `group_name=_constants.GROUP_NAME`.
- `definitions.py` loads assets (`load_assets_from_package_module(..., group_name=...)` or an explicit list), defines jobs with `utils.define_asset_job(_constants.DOMAIN, "<job_name_end>", all_assets)` (the common helper, never raw `dagster.define_asset_job`), and wires schedules with `default_status=env_id.default_schedule_status`.
- Partitioned API modules use `DailyPartitionsDefinition` + `build_schedule_from_partitioned_job`.
- Snowflake SQL lives in a `sql/` directory and is read at runtime; the small create/stage/copy helper statements are inlined as module constants (follow the exemplar).
- Schedules stagger by a few minutes when a module has several (see `claude_analytics`).

### 3. Write the module directory

Create `sharkninja/<module>/` with the file set from the chosen template. Fill in everything the user provided; leave a `# TODO(<module>): ...` comment anywhere the real source schema, query, pagination, or parsing logic must be supplied. Every file must be syntactically valid Python so `dg` can load it.

Standard file set per template is listed in each template. At minimum every module has:

```
sharkninja/<module>/
|-- __init__.py
|-- _constants.py
|-- definitions.py
|-- assets/
|   |-- __init__.py
|   |-- <module>_assets.py
```

Do not create a `<module>.md` here - documentation is a separate step (see below). Do not add an Environment Variables file or write any secret values.

### 3b. Generate tests

After writing the module, generate a matching test directory:

```
tests/unit/sharkninja/<module>/
|-- __init__.py
|-- test_<module>_assets.py
```

Follow existing test patterns in `tests/unit/sharkninja/`. Use pytest with mocked Dagster context (`build_asset_context`). Write both:

- **Positive-path tests:** asset function executes without error given valid mocked inputs; constants are defined and non-empty; definitions module exports `defs` with expected jobs/schedules.
- **Negative-path tests:** patch the env-var read the same way the positive-path tests do - mock the `get_value` call (`mock_envvar.return_value.get_value.return_value = ...` or `.get_value.side_effect = [...]`), the convention used throughout `tests/unit/`. Do NOT patch `EnvVar` itself to return `None`; that makes `EnvVar(...)` return `None` so `.get_value()` raises an incidental `AttributeError` rather than a meaningful error. To simulate a missing variable, set `get_value` to return `None` (in real Dagster `EnvVar(...).get_value()` returns `None` for an unset var, it does not raise on its own), then assert how the asset surfaces it - e.g. a clear downstream error when `None` reaches the connection/query path - rather than asserting the env-var read itself raises. Also cover malformed input data (empty file, bad JSON): handled gracefully or raising an informative exception.

Every test file must be syntactically valid Python. Use `unittest.mock.patch` for external dependencies (S3, Snowflake, SFTP). Do not make real network calls in unit tests.

Credential values in tests must be obviously fake, so no reader takes them for a real or redacted secret:

- Start each value with `fake-`, for example `fake-password`, `fake-api-key` or `fake-client-secret`.
- Do not use real-looking values, short values like `"p"`, or values copied from a `.env` file.
- Never read a real credential env var in a unit test. Mock the `get_value` call instead.

### 4. Register the module

The new module is not live until it is merged into the root definitions. Edit `sharkninja/definitions.py`:

- Add `from sharkninja.<module> import definitions as <module>_definitions` with the other imports (keep alphabetical ordering).
- Add `<module>_definitions.defs,` to the `dagster.Definitions.merge(...)` call.

Show the user the two-line diff and confirm before editing (this changes a shared root file).

### 5. Validate

Run the project loader to confirm the scaffold imports cleanly:

```bash
uv run dg list defs --json
```

If `uv` is not on PATH, fall back to its absolute install path (e.g. `/opt/homebrew/bin/uv`). Confirm the new group / jobs / schedules appear. If the load fails, fix the scaffold before reporting done. Do not print any env values that appear in loader warnings.

### 5b. Format and lint

Run the full formatting and linting suite to ensure the scaffold meets CI requirements:

1. Run: `invoke prepare-for-pr`
2. If it reports failures, examine the output and fix the issues in the generated files.
3. Then run explicitly to ensure both the module and tests are formatted:
   - `black sharkninja`
   - `isort sharkninja`
   - `black tests`
   - `isort tests`
4. Re-run `invoke prepare-for-pr` to confirm all checks pass.
5. If still failing after 3 fix attempts, present the remaining failures to the user and stop.

Do not suppress or disable any linter rule to make the code pass. Fix the code instead.

### 6. Generate documentation

Invoke the `dagster-module-docs` skill to generate `sharkninja/<module>/<module>.md`. This chains automatically; do not merely tell the user to do it separately. The cadence / lag notes gathered in step 1 feed directly into the docs skill's "Source File Cadence" section.

If the module has mostly `TODO` stubs (no real asset logic yet), generate the doc anyway with the structural information available (jobs, schedules, file tree, architecture skeleton). The user can re-run the docs skill later once business logic is filled in.

### 7. Flag what you stubbed

List every `TODO` you left and every default you assumed, so the user knows what must be completed before the pipeline is functional. Examples:

- "Left the Snowflake table column list as a single `RAW VARIANT` placeholder - replace with the real schema."
- "Assumed page-token pagination for `/v1/foo`; confirm against the API docs."
- "Stubbed the file glob as `*.csv`; set the real vendor filename pattern in `_constants.py`."

### 8. Test the pipeline locally

**\u26a0\ufe0f MANDATORY STOPPING POINT**: Ask the user before proceeding.

Present to user:
> The scaffold is complete, tests pass, and formatting is clean.
> Would you like to test the pipeline locally now?
> 1. Yes - start `dagster dev` and attempt to materialize the assets
> 2. No - I'll test manually later

If user selects Yes:

1. Start `dagster dev` in the background (this can take 2-3 minutes to load; do not cancel).
2. **\u26a0\ufe0f STOP**: Tell the user the Dagster UI is loading at http://localhost:3000. Ask them to navigate to the new module's assets, trigger a materialization, and report back with the result (success or error message).
3. Wait for the user to report.

If user selects No: skip to step 9.

### 9. Triage pipeline failures

If the user reports a pipeline failure (from step 8 or later manual testing):

1. Ask for the error message or traceback.
2. Diagnose the root cause (missing env var, schema mismatch, import error, API auth failure, wrong file path, etc.).
3. Apply the fix - respecting ALL guardrails:
   - NEVER edit any file under `sharkninja/common/`
   - Only edit files under `sharkninja/<module>/`, `tests/unit/sharkninja/<module>/`, or `sharkninja/definitions.py` (the registration line)
4. Re-run formatting:
   - `black sharkninja && isort sharkninja && black tests && isort tests`
5. Re-run `invoke prepare-for-pr` to confirm the fix passes CI checks.
6. **\u26a0\ufe0f STOP**: Ask the user to re-test in the Dagster UI.
7. Repeat this triage loop up to 3 times. If still failing after 3 attempts, present the full diagnostic summary (all 3 errors and attempted fixes) and stop. The issue likely requires domain expertise or external system access beyond what the scaffold can provide.

## Hard rules

- Never collect, store, write, echo, or log a secret value. Env var NAMES only.
- Never log, echo, or print a secret/credential env var value (keys, tokens, passwords, AWS creds) - neither during the skill's own execution nor in generated code. Read credentials off the injected resource and pass them only into the auth/connection path, never a log sink. Non-secret config (database/schema/warehouse names) may be logged. Strictly enforced. See "CRITICAL: secret handling" above.
- **Do not modify any file under `sharkninja/common/`.** If the scaffold requires functionality that common does not yet provide, flag it as a TODO for the user and proceed with a placeholder. Changing shared code requires a separate, dedicated PR with broader review.
- Do not write outside the session-shared repo working tree. Generated module output goes to `sharkninja/<module>/` and `tests/unit/<module>/`. The only other permitted writes are the one-line registration edit to `sharkninja/definitions.py` (step 4 - show the diff and get approval first) and the `.venv/` bootstrap in step 0 (build artifact, not committed). Confirm the output path before writing.
- Do not install packages, add dependencies, or run `npm`/`pip install` (exception: the initial `.venv` bootstrap in step 0 uses the already-declared `.[dev]` extras). If the source needs a library not already in the project, flag it for the user to add and review (per org policy, new packages must be vetted for malware before use).
- Do not enable, configure, or activate any connector/integration (no live API calls during scaffolding, no SFTP connections, no Snowflake writes). Scaffolding is code generation only.
- Do not output to `README.md`. The `<module>.md` doc is generated via the chained `dagster-module-docs` skill (step 6), not hand-written here.
- Keep generated prose/comments free of em-dashes; use a hyphen, comma, semicolon, colon, or parentheses.
- Every default you pick must be stated back to the user, not silently baked in.

## Stopping Points

- \u270b Step 0: If `.venv` creation or dependency install fails after retry
- \u270b Step 1: After gathering requirements (confirm template and defaults before writing)
- \u270b Step 4: Before editing `sharkninja/definitions.py` (shared root file; show diff, get approval)
- \u270b Step 5: If `dg list defs` fails after 2 fix attempts
- \u270b Step 5b: If `invoke prepare-for-pr` fails after 3 fix attempts
- \u270b Step 8: Before starting `dagster dev` (ask user permission)
- \u270b Step 8: After user tests in Dagster UI (await their result)
- \u270b Step 9: After each triage fix (await re-test result)
- \u270b Step 9: After 3 failed triage attempts (escalate to user with full diagnostics)

## Verification before reporting done

- The module directory exists with a valid `__init__.py`, `_constants.py`, `assets/`, and `definitions.py`.
- Test files exist at `tests/unit/sharkninja/<module>/` with both positive and negative path tests.
- No generated file contains a literal secret value; credentials are referenced only by env var name via `EnvVar(...)` or a resource.
- No generated asset/op/resource logs a secret/credential value: grep the new module for `log` / `print` and confirm no credential (API key, token, password, AWS key, or `EnvVar(...).get_value()` for a secret) reaches a log/print sink. Non-secret config like the database/schema/warehouse name may appear. The skill's own run never echoed a credential either.
- `definitions.py` (root) imports and merges the new module (if step 4 was approved).
- `uv run dg list defs` loads without error and the new definitions appear.
- `invoke prepare-for-pr` passes (or remaining failures are presented to the user).
- No file under `sharkninja/common/` was modified.
- No helper duplicates something already in `sharkninja/common` (Snowflake client, stage/COPY, SFTP, S3 paths, timestamps, partitions).
- Any Snowflake table the module writes includes a `_loaded_at TIMESTAMP_TZ NOT NULL` column and is loaded via the common `_loaded_at`-populating path (or the gap is flagged as a `TODO`).
- Table DDL uses `CREATE TABLE IF NOT EXISTS` (never `CREATE OR REPLACE TABLE`); full-replace loads `TRUNCATE` before `COPY INTO` (AGENTS.md idempotent-DDL rule).
- Asset jobs are built with `utils.define_asset_job(_constants.DOMAIN, ...)` (domain-prefixed name + `domain` tag), not raw `dagster.define_asset_job`; `_constants.py` defines `DOMAIN = division.DomainName(...)`.
- `sharkninja/<module>/<module>.md` was generated by the chained docs skill.
- Every stub is a clearly-marked `TODO` and every assumed default was reported to the user.
