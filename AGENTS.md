# Sharkninja Dagster Data Platform

Always reference these instructions first and fallback to search or bash commands only when you encounter unexpected information that does not match the info here.

This is a [Dagster](https://docs.dagster.io/) project that copies data from various sources into an [Amazon S3 bucket](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html) and then from that S3 bucket into a [Snowflake database](https://docs.snowflake.com/). [Invoke](https://www.pyinvoke.org/) is used for common software development tasks.

## Working Effectively

### Bootstrap Environment
- Use Python 3.12 or higher (currently using Python 3.12.3).
- Create virtual environment: `python -m venv .venv`
- Activate virtual environment: `source .venv/bin/activate`
- Install dependencies: `pip install -e ".[dev]"` 
  - **NETWORK WARNING**: Installation may fail due to PyPI timeouts. If it fails, use `pip install --timeout 1200 -e ".[dev]"` 
  - If complete installation still fails, install core packages individually: `pip install --timeout 1200 invoke black isort mypy pylint dagster==1.10.12`
  - **NEVER CANCEL** long-running pip installs - they can take 5-15 minutes due to large dependency trees.

### Build and Development Commands - VALIDATED WORKING
- Format Python code: `invoke format-python` -- takes ~3 seconds. NEVER CANCEL.
- Type check: `invoke type-check` -- takes ~2 seconds (will show import errors if dependencies not fully installed).
- Analyze Python code: `invoke analyze-python` -- takes ~5 seconds (will show import errors if dependencies not fully installed).
- Find duplicate Python code: `invoke analyze-duplicate-code` -- CI runs it as its own job.
- Prepare for PR: `invoke prepare-for-pr` -- runs format-python, type-check, analyze-python, analyze-duplicate-code, and format-sql.
- Run unit tests: `invoke test-units` -- requires coverage and pytest to be installed.
- List all tasks: `invoke --list`

### Dagster Application
- Start Dagster UI: `dagster dev` -- requires `dagster-webserver` package to be installed.
  - Opens web interface at http://localhost:3000
  - **NEVER CANCEL**: Startup can take 2-3 minutes for large codebases.
- Get help: `dagster --help` or `dagster dev --help`

### SQL Commands
- Format SQL: `invoke format-sql` -- requires sqlfluff to be installed.
- Analyze SQL: `invoke analyze-sql` -- requires sqlfluff to be installed.

## Validation

### Required Environment Variables
Create a `.env` file in the repository root with these variables for local development:
- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY` 
- `SNOWFLAKE_DATABASE` (your personal development database name)
- `SNOWFLAKE_USER` (your SharkNinja email address)
- `DAGSTER_AWS_ACCESS_KEY_ID` (for new S3 resource)
- `DAGSTER_AWS_SECRET_ACCESS_KEY` (for new S3 resource)
- Additional variables may be needed depending on the specific pipeline.

### Manual Testing Scenarios
- Always run `invoke prepare-for-pr` before creating pull requests.
- Test your changes by running individual invoke commands to ensure code quality.
- If working on Dagster assets, use `dagster dev` to test in the UI.
- Always manually validate code changes by running the related invoke commands.

### CI Build Requirements  
The CI pipeline (.github/workflows/continuous-integration.yml) requires:
- `invoke type-check` to pass
- `invoke analyze-python` to pass  
- `invoke analyze-duplicate-code` to pass
- `invoke analyze-sql` to pass
- `invoke test-units` to pass
- Code must be formatted (checked with `black --check` and `isort --check`)

## Repository Structure

### Production Code
- `sharkninja/`: Main production code organized by data source
  - `common/`: Shared utilities, constants, and Dagster resource definitions
  - `definitions.py`: Main Dagster definitions file that merges all sources
  - 25+ data source modules (amzn_sp, gfk, salesforce, etc.)

### Tests  
- `tests/unit/`: Unit tests (mirror structure of sharkninja/)
- `tests/integration/`: Integration tests
- `tests/end_to_end/`: End-to-end tests

### Configuration
- `setup.py`: Python package dependencies and versions
- `pyproject.toml`: Tool configurations (Black, isort, mypy, sqlfluff)
- `tasks.py`: Invoke task definitions
- `.pylintrc`: Pylint configuration

### Key Files to Know
- `sharkninja/common/definitions.py`: Contains shared Dagster resources (S3, Snowflake, Sling connections)
- `sharkninja/common/env_id.py`: Environment detection logic (DEV/STG/PROD)
- Template for new sources: `sharkninja/bootstrap_project/`

### Repo-Specific Agent Skills
- `.agents/project-skills/`: Vendor-neutral agent skills authored for this repo (committed; distinct from `.agents/skills/` which is gitignored). Each subdirectory contains a `SKILL.md` and any helper assets. Tools that auto-load skills from a different path (e.g. Claude Code reads `.claude/skills/`) should symlink or be configured to read from here. Currently includes:
  - `.agents/project-skills/dagster-module-docs/`: Generates the doc file `sharkninja/<module>/<module>.md` for a Dagster module, modeled on `sharkninja/migrated_new_horizon_monthly/migrated_new_horizon_monthly.md`. Also renders the module's Mermaid architecture diagrams (asset-dependency flowchart, source->S3->Snowflake data-flow, and partition/backfill diagrams when partitioned); for a diagram-only request it can render those in chat without writing the file.
  - `.agents/project-skills/dagster-scaffold-module/`: Scaffolds a module from one of four templates: HTTP API, file drop, Snowflake export, or GraphQL.
- **Always invoke the `dagster-module-docs` skill** for any request to document, write a README for, summarize, OR diagram/visualize/explain the architecture of a module under `sharkninja/<module>/` (e.g. "document gfk module", "write a README for salesforce", "diagram the tiktok_shop pipeline", "show the asset graph for claude_analytics"). It produces the doc plus the Mermaid architecture diagrams, and for a diagram-only request it can render the diagrams in chat without writing the file. Do not improvise or fall back to `dagster-expert` for these tasks — `dagster-module-docs` is the only authoritative path. If the skill is not visible in your skill list, stop and tell the user the skill is not registered in your harness rather than proceeding without it.
- **Invoke the `dagster-scaffold-module` skill** to start a new source module (e.g. "scaffold a new dagster module for `<source>`", "create a pipeline that pulls from `<X>`"). It is the structured alternative to copying `sharkninja/bootstrap_project/` by hand.

## Code Standards

### Required Before Each Commit  
- Run `invoke format-python` (formats with black and isort)
- Run `invoke analyze-python` (Pylint static analysis)
- Run `invoke analyze-duplicate-code` (Pylint duplicate-code check)
- Run `invoke type-check` (Mypy type checking)
- Run `invoke test-units` (unit tests, must have 80%+ coverage for new files)

### Style Guidelines
- Follow the [Google Python Style Guide](https://google.github.io/styleguide/pyguide.html). Do NOT use Pyink.
- Include type annotations in every function signature.
- Use [Pytest](https://docs.pytest.org/en/stable/) for unit tests.
- Within each Python file, organize the code in the [way that a newspaper
  article](https://github.com/jnguyen095/clean-code/issues/28) is organized.
  Put the highest-level public functions and classes at the top. Put the
  lowest-level protected functions and classes at the bottom. Within classes,
  put public functions at the top, protected functions at the bottom.
- In general, you are not allowed to disable Pylint messages. An exception is
  disabling `protected-access` for unit tests. Unit tests may directly access
  protected code.
- Use `import` statements for packages and modules only, not for individual
  types, classes, or functions. Exceptions are the `typing`, `collections.abc`,
  and `typing_extensions` modules; symbols should be imported directly from
  these three modules to support static analysis and type checking.
- Docstrings must be descriptive style (e.g., `"""Fetches rows from a
  Bigtable."""`) not imperative style (e.g., `"""Fetch rows from a
  Bigtable."""`). Docstrings for Dagster assets describe the created data
  set--not what the function does.

### Dagster-Specific Guidelines  
- Use existing Dagster resources from `sharkninja/common/definitions.py` for AWS S3, Snowflake, and Sling connections.
- Do NOT reimplement connection logic for these systems.
- New data sources should follow the pattern in `sharkninja/bootstrap_project/`.
- **Always invoke the `dagster-expert` skill** (located in `.github/skills/dagster-expert/`) before answering any question or performing any task that involves Dagster concepts — including assets, materialization, jobs, schedules, sensors, components, data pipelines, or the `dg` CLI. This skill contains authoritative reference documentation for Dagster and must be consulted before any Dagster-specific implementation or review.

## Common Tasks

### Adding a New Data Source
- Copy `sharkninja/bootstrap_project/` as a template
- Update `sharkninja/definitions.py` to include your new source
- Follow existing patterns in other source modules

### Working with Environment Variables
- Use `dagster.EnvVar()` for environment variable access in Dagster assets
- Store local values in `.env` file (not committed to git)
- See examples in `sharkninja/common/definitions.py`

### Installing Additional Dependencies
- Add to `setup.py` in appropriate section (install_requires or extras_require["dev"])
- Pin versions to match existing patterns
- Run `pip install -e ".[dev]"` to install locally

## Troubleshooting

### Installation Issues
- Network timeouts are common - use `--timeout 1200` with pip
- If full installation fails, install core tools individually
- Check .gitignore excludes temporary files and caches

### Development Issues  
- Import errors in type-check/analyze-python are normal if dependencies aren't fully installed
- SQL commands require sqlfluff to be installed separately
- Dagster dev requires dagster-webserver package

### Build/CI Issues
- Always run `invoke prepare-for-pr` before pushing
- Check that all invoke commands pass locally
- Ensure environment variables are properly configured

## Code Review Checklist

When reviewing pull requests, check all of the following. Raise a concern for any item that is violated.

### Never Update `.env_example`

Do not add, remove, or modify a `.env_example` file in this repository.

- Raise a review comment on any pull request that creates, edits, renames, or deletes `.env_example`.
- Local development environment variables belong in a developer's uncommitted `.env` file, not in a committed example file.

### Assets Must Be Covered by Jobs

Every Dagster asset must be included in at least one `define_asset_job()` selection. An asset that is not covered by a job cannot be scheduled or triggered automatically.

- Load assets via `utils.AssetLoader(domain_name).load(module)` where `domain_name` comes from the domain's `_constants.py` (e.g., `_constants.DOMAIN`), and store the result in a variable.
- Define a job for every loaded asset list using `utils.define_asset_job()` from `sharkninja/common/utils.py`. Pass the loaded assets as `selection`.
- Verify that no asset list is left out of all job definitions. It is acceptable for multiple jobs to share the same assets (e.g., when grouping related modules into a "train"), but every asset must appear in at least one job.

Incorrect (asset with no job):
```python
_my_assets = _asset_loader.load(my_module)
# No job defined for _my_assets
defs = dagster.Definitions(assets=_my_assets)
```

Correct:
```python
_my_assets = _asset_loader.load(my_module)
_my_job = utils.define_asset_job(_constants.DOMAIN, "my_job_name", _my_assets)
defs = dagster.Definitions(assets=_my_assets, jobs=[_my_job])
```

### Job Naming and Tagging

- Use `utils.define_asset_job(domain_name, job_suffix, assets)` from `sharkninja/common/utils.py` instead of calling `dagster.define_asset_job()` directly. The `job_suffix` parameter is the descriptive part appended after the domain prefix. This function automatically prepends the domain name and adds the `domain` tag.
- Job names must follow the pattern `{domain}_{descriptive_name}`, e.g., `zoom_agent_performance`.
- Do not define a local helper wrapper around `dagster.define_asset_job()` in domain modules unless there is a specific need (such as adding a retry policy). Even then, that wrapper must delegate to `utils.define_asset_job()` for the name and tag.

### Schedules and Sensors Must Respect Environment

Every schedule must set `default_status=env_id.default_schedule_status`. Every sensor must set `default_status=env_id.default_sensor_status`. These values are `STOPPED` in DEV and `RUNNING` in STG/PROD, preventing unintended execution in development environments.

- Import `env_id` from `sharkninja.common`.
- Pass `default_status=env_id.default_schedule_status` to every `ScheduleDefinition`, `build_schedule_from_partitioned_job()` call, and `@dagster.schedule()` decorator.
- Pass `default_status=env_id.default_sensor_status` to every `@dagster.run_status_sensor()` or `@dagster.sensor()` decorator.

Incorrect:
```python
dagster.ScheduleDefinition(cron_schedule="0 6 * * *", job=_my_job)
```

Correct:
```python
dagster.ScheduleDefinition(
    cron_schedule="0 6 * * *",
    job=_my_job,
    default_status=env_id.default_schedule_status,
)
```

### Do Not Duplicate Code From the Common Module

The `sharkninja/common/` directory contains shared utilities. Before adding new logic, check whether it already exists there. Common patterns that must NOT be reimplemented in domain modules:

| Need | Use instead |
|------|-------------|
| Load assets from a module | `utils.AssetLoader(domain).load(module)` |
| Define an asset job | `utils.define_asset_job(domain, name, assets)` |
| Upload a file to S3 | `utils.upload_to_s3()` or `utils.upload_file_to_s3()` |
| Download a file from SFTP | `utils.download_file_from_sftp()` |
| Compress a file | `utils.gzip_file()` |
| Convert JSON records to CSV | `utils.convert_to_csv()` |
| Convert CamelCase to snake_case | `utils.to_snake_case()` |
| Quote a Snowflake identifier | `utils.quote_snowflake_identifier()` |
| Escape a SQL literal | `utils.escape_sql_literal()` |
| Log SQL (with credential redaction) | `utils.log_sql()` |
| Detect current environment | `env_id.environment`, `env_id.path` |
| S3 / Snowflake bucket names | `constants.BUCKET`, `constants.NEW_AWS_BUCKET`, `constants.SFTP_S3_BUCKET` |
| Compute kind strings | `constants.S3`, `constants.SNOWFLAKE`, `constants.SFTP` |
| Snowflake client base class | Subclass `snowflake.BaseClient` from `sharkninja.common.snowflake` |

If you find functionality in a domain module that duplicates something already in `sharkninja/common/`, flag it as a duplication issue and suggest moving the logic to `common/` (or replacing it with the existing utility).

### Do Not Redefine Shared Resources

Use the resources defined in `sharkninja/common/definitions.py`. Do not create new `SnowflakeResource`, `S3Resource`, or `SlingResource` instances in domain-level `definitions.py` files unless the domain genuinely requires a separate account/connection (e.g., a US-region Snowflake account). When a separate resource is required, document the reason with a comment.

- Preferred shared resources: `s3_resource`, `new_s3_resource`, `snowflake`, `snowflake_us`, `sling`, `dlt_resource`, `io_manager`.
- Domain-specific connection credentials (e.g., a vendor API key) may require a domain-local `ConfigurableResource` — that is acceptable.

### New Modules Must Be Registered in `sharkninja/definitions.py`

Every new data source module must be imported and included in the `dagster.Definitions.merge()` call in `sharkninja/definitions.py`. A module that is omitted will be silently ignored.

### Constants

Domain-specific constants (group names, schema names, retry policies, cron strings, partition window sizes, etc.) that are shared across a domain's files should be placed in the domain's `_constants.py` file. If a constant is used within a single file, it is fine for that constant to be defined in that file. Avoid magic numbers and magic constants in general. Name constants.

### SQL Files Must Live in the Domain's `sql/` Subdirectory

- All `.sql` files must be placed in `{domain}/sql/`.
- File names should be lower-case with underscores, describing the operation (e.g., `select_next_date_per_account.sql`, `create_table_agents.sql`).
- SQL files shared across domains belong in `sharkninja/common/sql/`.
- Do not embed multi-line SQL strings directly in Python files; put them in `.sql` files and load them via `snowflake.BaseClient.execute_domain_script()` for domain-specific scripts or `snowflake.BaseClient._execute_common_script()` for shared scripts in `sharkninja/common/sql/`.

### `CREATE TABLE` Statements Must Use `CREATE TABLE IF NOT EXISTS`

All `CREATE TABLE` SQL scripts must use `CREATE TABLE IF NOT EXISTS` so they are idempotent. Changing a `CREATE TABLE IF NOT EXISTS` script does not alter an existing table — schema changes (adding/removing/renaming columns) require an explicit `ALTER TABLE` migration script run separately.

### Every Snowflake Table Must Include a `_loaded_at` Tracking Column

Every Snowflake table created in this project must include a `_loaded_at TIMESTAMP_TZ NOT NULL` column so that ingestion timing can be audited. Raise a review comment if a new `CREATE TABLE` script is missing this column.

### Snowflake Object Names Must Not Contain Test or Placeholder Words

No Snowflake object - database, schema, table, view, stage, file format, warehouse, sequence, or similar - may have a production name that contains `test` or other throwaway/placeholder tokens. This includes the literal SQL identifiers in `.sql` files (`CREATE`, `COPY INTO`, stage URLs, `USE`) and the constants that build them in `_constants.py` (e.g. `SCHEMA_NAME`, `TABLE_NAME`, `*_STAGE`, `GROUP_NAME`).

Tokens to flag (case-insensitive, as whole words or embedded substrings): `test`, `DATA_LAKE_TEST`, `data_lake_test`, `tmp`, `temp`, `dummy`, `sample`, `scratch`, `staging_test`, `foo`, `bar`, `baz`, `todo`, `xxx`, `delete_me`, `do_not_use`, `_old`, `_new`, `_copy`, `_bak`, `_v2` (and similar). These leak development scaffolding into the production data lake.

Raise a concern for any new or renamed Snowflake object whose name contains such a token. Test-only objects belong in the test suite and fixtures (where a `test` name is expected and fine), not in committed pipeline code. If a name legitimately contains one of these substrings (for example a real source named `latest`), note it and let the author confirm.

### Test Databases (`DATA_LAKE_TEST`, `data_lake_test`) Must Never Be Referenced

The Snowflake test database names `DATA_LAKE_TEST` and `data_lake_test` must never be referenced in committed production code. These are test databases and are not valid production targets.

Flag any occurrence of `DATA_LAKE_TEST` or `data_lake_test` in committed code, including:

- Python string literals, constants in `_constants.py` or `constants.py`, and resource or connection configuration.
- SQL identifiers in `.sql` files: `USE DATABASE`, fully-qualified `db.schema.table` names, `CREATE`, `COPY INTO`, `MERGE`, stage URLs.
- YAML/config files, `dagster.yaml`, `dagster_cloud.yaml`, and workflow definitions.
- Committed defaults and example values, including `.env.example`-style files and docstrings that would be copy-pasted into real code.

The database is never named in code at all — it comes from the `SNOWFLAKE_DATABASE` environment variable resolved through the shared Snowflake resource in `sharkninja/common/definitions.py`. Schemas are per-module constants set via `create_and_set_schema`.

Incorrect:
```python
APAC_SNOWFLAKE_DATABASE = "data_lake_test"
```

```sql
USE DATABASE DATA_LAKE_TEST;
```

Correct:
```python
database = dagster.EnvVar("SNOWFLAKE_DATABASE")
```

### Personal Development Databases (`sn_dev_*`) Must Never Be Referenced

Personal development databases follow the pattern `sn_dev_<developer>` (for example `sn_dev_abc`, `SN_DEV_XYZ`). These exist only for an individual developer's local work and do not exist in STG or PROD, so any committed reference to one will fail outside that developer's environment.

Flag any occurrence of an `sn_dev_`-prefixed identifier (case-insensitive, in any form — `sn_dev_`, `SN_DEV_`, quoted or unquoted) in committed code, including:

- SQL identifiers in `.sql` files: `USE DATABASE`, fully-qualified `db.schema.table` names, `CREATE`, `COPY INTO`, `MERGE`, stage URLs.
- Python string literals, constants in `_constants.py`, and resource or connection configuration.
- YAML/config files, `dagster.yaml`, and workflow definitions.
- Committed defaults and example values, including `.env.example`-style files and docstrings that would be copy-pasted into real code.

The database is never named in code at all — it comes from the `SNOWFLAKE_DATABASE` environment variable resolved through the shared Snowflake resource in `sharkninja/common/definitions.py`. Schemas are per-module constants set via `create_and_set_schema`.

Incorrect:
```sql
CREATE TABLE IF NOT EXISTS sn_dev_abc.zoom.agents (...);
```

```python
_DATABASE = "SN_DEV_ABC"
```

Correct:
```sql
-- No database qualifier; the connection supplies it.
CREATE TABLE IF NOT EXISTS agents (...);
```

This applies to `tests/` as well. A test may use a generic placeholder (`sn_dev_abc`) when exercising database-name handling, but must never contain a real developer's database name. Tests must not depend on a personal database being reachable — connections belong behind fixtures or mocks, configured from `SNOWFLAKE_DATABASE`.

### Type Annotations on Every Function

Every function and method signature must have complete type annotations for all parameters and the return type. Omitting annotations will cause `invoke type-check` to fail. `None` return types must be explicitly annotated.

### Docstrings Must Be Descriptive, Not Imperative

For Dagster assets, the docstring describes the data set that is produced.

Incorrect (imperative):
```python
@dagster.asset
def fetch_agent_performance(...):
    """Fetches agent performance records from the Zoom API and stores them in S3."""
```

Correct (descriptive):
```python
@dagster.asset
def fetch_agent_performance(...):
    """Agent performance records from the Zoom API, stored in S3 as a compressed CSV."""
```

### Use Module-Level Imports Only

Import packages and modules, not individual names from them (except from
`typing`, `collections.abc`, and `typing_extensions`).

Incorrect:
```python
from sharkninja.common.utils import define_asset_job, AssetLoader
```

Correct:
```python
from sharkninja.common import utils
# then use utils.define_asset_job(...), utils.AssetLoader(...)
```

### Newspaper Article Code Organization

Within each Python file, organize code so the highest-level, most public functions and classes appear at the top, and the lowest-level, most private helpers appear at the bottom. In classes, public methods come before protected/private methods.

### Sensitive Values Must Use `dagster.EnvVar()`

Never hardcode credentials, API keys, passwords, or account identifiers as string literals. Always use `dagster.EnvVar("VAR_NAME")` so values are resolved at runtime from environment variables. New environment variable names must be documented and provisioned in all environments before merging.

### Comments Must Explain the Reasoning Behind the Code, Not Describe What It Does

Code comments must be concise and explain a non-obvious reason behind the code, not narrate what the code does, how it evolved, or who decided what. A comment should read the same to someone with no memory of how the PR came together.

Comments should state the durable business or technical constraint, not the conversation that produced it. If traceability to a decision is required, keep that in a ticket, ADR, or PR rather than naming people or discussions inline.

Comments must never contain:
- A story or conversation in place of the actual constraint (e.g., "per discussion with X", "after debugging with Y", "as requested in review")
- Run history or decisions made across runs/iterations (e.g., "tried X first, switched to Y", "this used to be Z", "changed on 2024-03-01")
- A restatement of what the code obviously does (the "what") instead of the reason it's needed (the "why")
- References to the current task, ticket, or PR (e.g., "fix for GDPM-1234", "added for the new ingestion flow")

Incorrect (restates the next line instead of explaining why it's needed):
```python
# Create a cursor
cursor = connection.cursor()

# Legacy positional behavior: preserve old logic exactly
select_exprs = [f"${i}" for i in range(1, len(columns) - 1)]
```

Correct (the second either states the actual constraint, or the first is deleted since the code already says it):
```python
cursor = connection.cursor()

# No source_columns means no header to map by name, so assume the SELECT already matches column order
select_exprs = [f"${i}" for i in range(1, len(columns) - 1)]
```

Raise a review comment on any comment that tells a story, references run/decision history, restates the "what", or references the current task instead of stating a durable "why".

### Prose Must Follow Simplified Technical English (ASD-STE100)

**Always invoke the `ste-writing-review` skill** (`.github/skills/ste-writing-review/`) for changed comments, docstrings, docs, and PR descriptions.

### PR Titles and Commits Must Reference a Ticket Number

Every pull request title and every commit message must include a ticket number (e.g. `GDPM-12344`, `ITSD-432938`), so the change is traceable to its originating work item.

Exception: this is not required for generic upkeep with no tracked work item behind it — e.g. updating agent instructions (AGENTS.md, copilot-instructions.md, skill files), READMEs, or other documentation.

Incorrect:
```
Fix flaky retry logic in gfk ingestion
```

Correct:
```
GDPM-12344: Fix flaky retry logic in gfk ingestion
```

Raise a review comment on any PR title or commit message that lacks a ticket number, unless the change is purely agent-instruction, README, or other documentation upkeep.
