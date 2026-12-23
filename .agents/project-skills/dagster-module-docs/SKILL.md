---
name: dagster-module-docs
description: Generate or update the per-module documentation file for a Dagster module under sharkninja/, including rendered Mermaid architecture diagrams. Use when the user asks to "document a dagster module", "generate a README for <module>", "update the docs for <pipeline>", or to "diagram / visualize / show the architecture of" a module. Output filename is `<module>.md` (not README.md). Produces docs in the same style as sharkninja/migrated_new_horizon_monthly/migrated_new_horizon_monthly.md, with auto-derived asset/job/schedule tables, a Mermaid asset-dependency flowchart and source->S3->Snowflake data-flow diagram, partition/backfill diagrams when partitioned, endpoint-level API doc links (when applicable), and best-effort prose for overview/architecture/API sections. For a diagram-only request it can render the diagrams in chat without writing the file.
context: fork
agent: dagster-docs-writer
background: false
---

# Dagster Module Docs

Generate the per-module documentation file for a Dagster pipeline module under `sharkninja/<module>/`.

## Output filename

Write the documentation to `sharkninja/<module>/<module>.md` - the filename matches the directory name. **Do not write `README.md`.** If a `README.md` already exists in the module, leave it alone and write the new file alongside it.

## When to use this Skill

User says any of (or similar prompts):
- "document the `<module>` module"
- "generate / write / create a README for `<module>`"
- "refresh / update the docs for `<module>`"
- "diagram / visualize / draw the architecture of `<module>`"
- "explain how `<module>` works" / "show the asset graph for `<module>`"

If the module path is ambiguous, ask. Otherwise default to `sharkninja/<module>/`.

If the user only wants diagrams (not the full doc), render the Mermaid diagrams and the one-paragraph architecture summary directly in chat and skip the file write. Otherwise write the full `<module>.md`.

### Sample prompts

Any of these should invoke this skill:

- "Document the `amzn_sp` module."
- "Generate a README for `sharkninja/migrated_new_horizon_monthly`."
- "Write docs for the `sfcc_inventory_emea` pipeline."
- "Create a `<module>.md` for `sharkninja/magento` using the dagster-module-docs skill."
- "Refresh the docs for `apac_supply_chain`. I just added two new assets."
- "Run dagster-module-docs against `sharkninja/<module>`."
- "Diagram the `tiktok_shop` pipeline." / "Visualize the asset graph for `claude_analytics`."
- "Explain the architecture of `gfk` with diagrams."

Note on filename: regardless of how the user phrases the request (including "README"), output is always written to `sharkninja/<module>/<module>.md`.

## Reference template

The canonical style is [sharkninja/migrated_new_horizon_monthly/migrated_new_horizon_monthly.md](../../../sharkninja/migrated_new_horizon_monthly/migrated_new_horizon_monthly.md). Mirror its sections and table layouts. Do not invent new top-level sections unless the module clearly needs them (e.g. a module without an external API drops the "API Details" section). Drop the "Partitions and Backfill" subsection entirely if the module has no `*PartitionsDefinition`.

Sections, in order:

1. Title + one-line tagline
2. Overview (1 short paragraph + Data Sources table if applicable + Source File Cadence subsection if the source has its own publish rhythm; see below)
3. Architecture (Mermaid asset-dependency flowchart grouped by stage, plus a source->S3->Snowflake data-flow diagram; see "Architecture diagrams" below)
4. Snowflake Tables (if module writes to Snowflake)
5. Jobs and Schedules (table) + Partitions and Backfill subsection (only if partitioned; include the Mermaid partition + backfill diagrams there)
6. Module Structure (file tree)
7. API Details (if module talks to an external HTTP API): Authentication, Pagination, Rate Limiting, plus any per-endpoint quirks

Do not include an Environment Variables section. Environment variables are intentionally not documented in module-level docs.

Drop any section that doesn't apply. Don't pad.

## Architecture diagrams (Mermaid)

The Architecture section (and the Partitions and Backfill subsection) render as Mermaid, not ASCII. Copy-paste templates live in [reference/diagram-patterns.md](reference/diagram-patterns.md). Produce:

- An **asset-dependency flowchart** (`flowchart LR`), one node per asset, grouped into stage subgraphs (Auth / Extract / Land / Stage / Load / Transform / Publish). Every edge must trace to a real `deps=` / `ins=` / parameter-name dependency - never invent edges.
- A **source -> S3 -> Snowflake data-flow** diagram (`flowchart` or `sequenceDiagram`) annotated with the load method and unique key (MERGE on `<key>` / TRUNCATE+COPY / DELETE-window + COPY).
- **Partition + backfill** diagrams, ONLY when the module has a `*PartitionsDefinition`, placed in the Partitions and Backfill subsection.

Fan-out modules (the same chain repeated per shop / region / marketplace, e.g. `tiktok_shop` x 13 shops): draw ONE representative chain, label it generically, and add a small fan-out diagram stating the repeat count. Do not draw every copy; keep any single diagram under ~25 nodes.

Mermaid gotchas:

- Quote node text containing parentheses, colons, slashes, or commas: `id["load_orders (MERGE on id)"]`. Unquoted special characters break the parser.
- Node IDs are alphanumeric/underscore only - no periods or slashes in an ID.
- `sequenceDiagram` participant/alias text does NOT accept `<...>` (or its `&lt;...&gt;` entity form) or parentheses-with-slashes; use literal names there and reserve angle brackets/parens for quoted flowchart node text.
- Every asset appears in at least one diagram, except the fan-out representative case above.

## Workflow

### 1. Discover definitions

Try `dg` first because it sees what Dagster sees:

```bash
uv run dg list defs --json
```

Filter to the target module (group `<module>` or assets/jobs whose names start with the module's prefix). If `uv` / `dg` isn't available or the project fails to load, fall back to reading the source directly:

- Use `Glob` to list `sharkninja/<module>/**/*.py`.
- For each file, scan for `@asset`, `@multi_asset`, `define_asset_job(...)`, `build_schedule_from_partitioned_job(...)`, and `ScheduleDefinition(...)` references.
- For each `@asset`-decorated function, capture the function name and the first line of its docstring as the asset description.
- For the architecture diagram edges, capture each asset's `deps=` and `ins=`/`AssetIn(key=...)`, AND its function parameters. In Dagster a parameter whose name matches another asset's name is a real dependency and a visible asset-graph edge even without `deps=`/`ins=`; treat it as an edge. Exclude framework parameters: `context`, resource params (e.g. `snowflake`, `*_s3_resource`, anything typed as a Resource), and `config`. Example: in `sharkninja/claude_analytics/assets/activity_summary.py`, `claude_activity_summary_in_s3(context, claude_activity_summary_files, new_s3_resource)` depends on `claude_activity_summary_files` purely through the parameter name.
- For each schedule, capture `name`, `hour_of_day`, `minute_of_hour`, and `cron_schedule` if present.
- For each `*PartitionsDefinition(...)` call, capture the kwargs. If a kwarg references a constant by name (e.g. `start_date=_constants.PARTITION_START_DATE`), follow the reference into `_constants.py` to resolve the literal.

Do not enumerate environment variables. Skip any `EnvVar(...)` or `os.getenv(...)` references entirely; they are not documented at the module level.

Build a mental model: every asset, every job + its asset selection, every schedule + its time, and the partition definition. This list is your structural source of truth - every entry must appear in the final document.

### 2. Read the code for prose-worthy details

After discovery, read:

- `_constants.py` / `constants.py` - schema names, table names, endpoint URLs, page sizes, schedule hours, partition start
- `_api.py` (or equivalent client module) - pagination patterns, retry rules, auth method, per-endpoint quirks
- `definitions.py` - schedule wiring, `hour_of_day` / `minute_of_hour` (used for the schedules table and any staggering note)
- `assets/*.py` - docstrings on each asset (use as the asset description)
- `partitions/*.py` (if present) - partition class, `start_date`, `end_offset`, `timezone`

Pull retry/pagination/rate-limit details directly from the code. Quote header names and exact retry counts - those are the high-value bits a reader cannot infer from a generic template.

### 3. Document source file cadence (when relevant)

Some modules ingest files that an upstream system drops on its own rhythm: SFTP exports, S3 partner buckets, third-party reporting feeds. For those, add a `### Source File Cadence` subsection directly under the Data Sources table. Skip the subsection entirely for modules that pull from an HTTP API on demand or that own their own writes (no separate "drop" cadence).

What to capture, when verifiable:

- Which weekdays / days of month files actually arrive on
- How far behind the drop date the data itself reaches (lag in days), measured against an in-file timestamp column (e.g. `Started`, `Last Modified`, `posted_date`)
- Whether weekend / off-day data appears in the next drop or is genuinely missing
- The cheapest "no data lost" check (typically: row count is strictly non-decreasing across consecutive drops)

How to verify before writing:

- If the module writes to Snowflake and the table has a `_loaded_at` (or equivalent) plus a content-timestamp column, **query the table for the most recent ~4 weeks** before claiming a cadence. Group by `DATE(_loaded_at)` and `DAYNAME(_loaded_at)`; compute `MAX(<content_timestamp>)` and `DATEDIFF` for the lag. Reading the code is not enough; the upstream's publish rhythm is not in the code.
- Include the verification query verbatim in the doc, fully qualified to the production database (e.g. `data_lake.<schema>.<table>`), so a future reader can re-run it.
- Note the verification date in the doc so readers know how stale the observation is.

Format as a bullet list, not a paragraph. Keep it factual; do not invent specific day-of-week rules (e.g. "Monday carries Saturday") unless the query data supports them. If you cannot verify, say so explicitly and flag in step 7.

Anti-patterns specific to this subsection:

- Do not assert a fixed day-of-week mapping (e.g. "Monday's drop always covers Sat + Fri") from a sample of one or two weeks. Lag often varies day to day.
- Do not omit the verification query when one is possible; the query is the most durable part of the section.
- Do not document cadence at all for modules with no drop pattern (pure API pulls, internal computations).

### 4. Find and link API documentation

For modules that integrate with an external HTTP API:

- Identify each unique endpoint the module hits. Endpoints usually live as constants in `_constants.py` (look for `*_ENDPOINT`, `*_URL`, or string concatenations of a base URL with a path).
- For each endpoint, find the official upstream API reference page using `WebSearch` or `WebFetch`. Confirm the URL resolves before adding it (do not link to docs you haven't verified exist).
- In the Data Sources table at the top of the document, make the `Endpoint` cell a markdown link to the official reference page for that endpoint. Example:

  ```
  | Pipeline | API Platform | Endpoint | Description |
  |----------|-------------|----------|-------------|
  | <pipeline> | <api host> | [`/v1/<path>`](https://<provider>.com/docs/api-reference/<path>) | <one-line description> |
  ```

- If you cannot find an authoritative doc URL for an endpoint, leave the endpoint as plain code and add a note in the "what I couldn't infer" section (final step) - do not guess a URL.
- Do not link to community wikis, blog posts, or third-party API explorers. Only the service provider's own developer docs.

### 5. Generate the document

Write to `sharkninja/<module>/<module>.md`. If the file exists, read it first, then ask the user whether to overwrite or merge. For merge, preserve any human-written prose paragraphs and only refresh the auto-derived tables (Data Sources, Jobs and Schedules, Module Structure).

**Do not document environment variables anywhere in the generated doc.** No Environment Variables section, no env var table, no inline env var references in prose, no code blocks showing env var values, defaults, or examples. If a reader needs to know what env vars a module reads, they can read the source. This is intentional.

Conventions:

- For clause separation in prose, use a single hyphen `-`, a period, a semicolon, a colon, a comma, or parentheses. Do not use em-dash (`—`), en-dash (`–`), or double hyphen (`--`).
- Architecture and partition/backfill diagrams use ```mermaid fences (GitHub renders them). The Module Structure file tree stays ASCII in a plain (untagged) code fence.
- Tables use `|` with a header separator row. No alignment colons unless migrated_new_horizon_monthly has them.
- Schedules table: show "Schedule (UTC)" in `HH:MM` and a "Cron" or "Daily" column.
- File tree under "Module Structure" uses `|--` ASCII drawing characters, not box-drawing unicode. Skip `__pycache__/`, `.pyc` files, and `.DS_Store`.

### 6. Apply Simplified Technical English (mandatory)

This step is mandatory. Do not skip it, shorten it, or report the work as done without it.

1. Read `.github/skills/ste-writing-review/SKILL.md`.
2. If you cannot read it, stop and tell the user. Do not finish the document.
3. Apply all its rules to prose that you write or change, including the length limit.
4. In merge mode, keep the existing human-written prose.
5. In a diagram-only request, check only the caption.
6. Rewrite the text yourself. Do not only list findings.
7. Read the final text again. Fix each rule break before you report.

Code fences are exempt from the length limit, so the step 3 query stays verbatim.

Split a long cadence finding into bullets. Use one fact for each bullet. Do not drop a fact.

Keep names, endpoint paths, cron strings, and code exact. Do not change a fact to shorten a sentence.

If an STE rule conflicts with a step 5 convention, the step 5 convention wins.

In your final report, say that you applied `ste-writing-review`. Name each sentence you left unchanged, and say why.

### 7. Flag what you couldn't infer

After writing, list to the user any section where you guessed or where the code was ambiguous. Examples:
- "Couldn't find an upstream doc URL for `/v1/foo/bar` - left it as plain code."
- "I assumed the 5-minute schedule stagger is intentional, but the rationale isn't in the code - confirm or edit."
- "Schedule cron interpreted from `hour_of_day=9` as `09:00 UTC daily`."

Don't bury this; the user explicitly asked for full auto-gen and needs to know which parts to verify.

## Anti-patterns

- Do not write generic filler like "This module follows Dagster best practices." Either say something specific or cut the section.
- Do not duplicate the asset chain in both prose and the architecture diagram. Diagram only.
- Do not list every constant from `_constants.py`. Tables/endpoints/schedule hours yes; internal page sizes and local dir names no.
- Do not invent endpoint URLs, retry counts, or API doc links. If they aren't in the code or aren't verifiable upstream, omit them and flag.
- Do not link to community-maintained API references when the service provider has its own docs.
- Do not add a "Future Work" or "TODO" section unless the user asks.
- Do not document environment variables - no section, no table, no inline references, no values. Env vars are out of scope for module-level docs.
- Do not output to `README.md`. Output filename is always `<module>.md`.
- Do not skip or defer the Simplified Technical English step (step 6). It is mandatory.

### Skill behavior - never echo environment values

The skill must never log, echo, or print environment variable *values* during its own execution. Do not run commands like `echo $FOO`, `env`, `printenv`, or anything that would surface a current process value. Do not include env values in error messages or status updates back to the user.

## Verification before reporting done

Re-walk the module's source files and confirm:

- Every `@asset`-decorated function in `sharkninja/<module>/` appears somewhere in the document (architecture diagram or asset list).
- Architecture and partition/backfill diagrams are Mermaid and every block parses (special characters in node text quoted; no `<...>`/parens in `sequenceDiagram` participants; node IDs have no periods or slashes). Fan-out modules draw one representative chain with the repeat count stated.
- Every `define_asset_job(...)` and every schedule (`build_schedule_from_partitioned_job` or `ScheduleDefinition`) is in the Jobs and Schedules table.
- The document contains no Environment Variables section, no env var table, and no inline env var names or values anywhere in prose, code blocks, or notes.
- Every endpoint constant in `_constants.py` (or wherever endpoints live) appears in the Data Sources table, and every link in that table resolves to a real upstream doc page.
- Step 6 ran. All prose follows the `ste-writing-review` rules. Names, paths, and cron strings are unchanged.
- The output file is named `<module>.md`, not `README.md`.

If any are missing or violated, fix the document before reporting back.
