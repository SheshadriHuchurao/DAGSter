# Nubimetrics

Mercado Libre marketplace sales data from the Nubimetrics Enterprise API, across
five Latin American markets, landed in Snowflake for competitive share analysis.

Ticket: GDPM-10195 (pipeline), under epic GDPM-8767 (Nubimetrics API integration).

## What the live API does that its documentation does not say

Access is gated on an IP allowlist held by the vendor: the development address
and the Dagster Cloud serverless egress pool. A call from anywhere else returns
`403 Forbidden` at the gateway, before the request reaches their backend.

| Behaviour | What the code relies on |
|---|---|
| Response envelope | `{results, hasMoreResults, continuationToken}` - all in the **body**; no header carries the token |
| Key casing | camelCase, as the DTO documents |
| Page size | **300**, not the documented 200 |
| `acceptsMercadopago` | lowercase p live; the vendor's own DTO is wrong |
| Undocumented fields | `offersFlex`, `offersFull`, both `Si`/`No` strings |

Each market's token reaches exactly the sixteen categories configured in
`expected_category_ids`, which the run checks live on every materialization -
the GDPM-10195 acceptance criterion "All 16 subscribed categories captured -
validate against live API response".

The full MLA chain was then materialized against a personal development database on the same day:

| Step | Result |
|---|---|
| `_categories` -> S3 -> Snowflake | `LOADED 16/16`, 1 file, 0 errors |
| `CATEGORIES` read back | 16 rows, 16 distinct ids, no null `_loaded_at` |
| `_sales_listings_file_s3` | 16/16 categories, **40,308 listings streamed** |
| `SALES_LISTINGS` COPY | `LOADED 40,308/40,308`, 1 file, 0 errors |
| Row check | 40,308 rows = 40,308 distinct `listing_id`, 0 blank ids |
| Typed columns | populated, `accepts_mercado_pago` TRUE (the lowercase COALESCE works), `offers_flex`/`offers_full` carrying Si/No |
| Schema | 58 columns |
| **MERGE re-run on the same file** | still 40,308 rows, **0 duplicate composite keys** |
| Timestamp semantics | `_loaded_at` advanced, `_retrieved_at` preserved |

So the COPY, the MERGE, the per-market stages, the streaming upload and the
idempotency guarantee are all confirmed against real data. The schedule ships
**enabled** - `env_id.default_schedule_status` decides, which is RUNNING
everywhere but DEV. See the schedule section below.

### Concurrency

Categories are fetched by a pool of `MAX_CONCURRENT_CATEGORIES` (8) workers.
They are independent requests, and measurement put **96% of a run in vendor
latency** (1047s of 1093s; the COPY was 22s and the MERGE under a second), so
concurrency is the only lever that matters.

Pages *within* a category stay sequential - page N+1 needs the continuation
token that arrives with page N. The token happens to be a page number (`"2"`,
`"3"`), so pages could in principle be fetched speculatively, but that is
undocumented and there is no total-count field to bound the fan-out.

Still streamed: workers push through a bounded queue (`RECORD_QUEUE_SIZE`, four
pages' worth) and the asset drains it, so memory stays flat however large a
market-month is - bounded by the queue plus one response page per worker, not by
the month. An unbounded queue would let fast categories race ahead until it held
the whole month.

Abandoning the stream cancels tasks that have not started. Without that the stop
flag was only seen inside the queue `put`, so every queued category still ran its
vendor requests before noticing - minutes of retries and a slice of the call
budget spent on records nobody would read. A task already in flight finishes its
current page, which is bounded by the worker count.

Two consequences worth knowing:

- **`_source_row` is per category, not global.** That is what the MERGE tiebreak
  needs, since a key always shares one category, and a global counter could not
  be deterministic with concurrent workers.
- **The throttle spaces request *starts*, not whole requests.** Holding the lock
  across the sleep serialises everything: measured, it reduced the pool to no
  concurrency at all, one request in flight at a time. Each worker claims the
  next slot under the lock and sleeps outside it.

Measured speedup: **2.9x** on four categories fetched concurrently (2,016
listings, 8 calls, 20.9s against ~62s sequential). With 16 categories at 8
workers the expectation is 5-6x, floored by the largest single category - MLA's
`MLA126131` is 44 pages, about 6 minutes on its own. So a market-month should
fall from ~19 minutes to roughly 6.

### Measured volumes and cost

One market-month (MLA, 2026-08) is **40,308 listings over 16 categories**, needing
roughly 150-250 calls. Categories vary hugely: `MLA417325` was 264 listings on one
page, `MLA126131` was 12,905 over 44 pages. Five markets on a lookback-window day is
therefore ~2,500 calls against the 30,000/day cap, so the budgets have ample room.

Runtime, not quota, is the real constraint: vendor latency runs 2-7s per call.
With categories fetched concurrently a market-month takes ~7 minutes and the
whole five-market job ~20, bounded by MLB's largest single category rather than
by the total - pages within one category cannot be parallelised.

## Source

Azure API Management fronts the vendor's service, hence the
`Ocp-Apim-Subscription-Key` header alongside the vendor's own `X-Token`.

Base URL: `https://am-apiservice-prod.azure-api.net`

| Endpoint | Purpose |
|---|---|
| `GET /corporateapi/api/v1/Categories` | The category ids a token may reach |
| `GET /corporateapi/api/v1/ItemsReport/Sales-Listings` | Listing sales |

Vendor documentation: "API Nubimetrics (Enterprise customers)" v1.1, dated
19/Apr/22. It contains a complete C# DTO for the response, which is where the
typed columns come from. Two parts of it disagree with each other; see
Known limitations.

Support: support@nubimetrics.com. Breaking-change and deprecation notices go only
to the account's User Admin email.

### Credentials are per market

The vendor issues a separate seller id, token and subscription key **per site**,
so a market is the unit of both configuration and failure.

| Variable | Holds |
|---|---|
| `NUBIMETRICS_{COUNTRY}_SELLER_ID` | Seller id, sent as the `SellerId` query param |
| `NUBIMETRICS_{COUNTRY}_X_TOKEN` | Nubimetrics token, sent as `X-Token` |
| `NUBIMETRICS_{COUNTRY}_SUBSCRIPTION_KEY` | Gateway key, sent as `Ocp-Apim-Subscription-Key` |

`{COUNTRY}` is one of `ARGENTINA`, `BRAZIL`, `CHILE`, `COLOMBIA`, `MEXICO`.
Fifteen variables in total.

Note the deliberate split: **credentials are keyed by country, assets by site
code.** The deployment secrets were created as `NUBIMETRICS_ARGENTINA_X_TOKEN`,
so `SiteConfig._env_var_prefix` derives from `country`; asset and job names keep
the Mercado Libre site code (`nubimetrics_mla_*`), which is the vocabulary the
vendor's API and the `SiteId` parameter use.

| Site | Market | Purchased categories |
|---|---|---|
| MLA | Argentina | 16 |
| MLB | Brazil | 16 |
| MLC | Chile | 16 |
| MCO | Colombia | 16 |
| MLM | Mexico | 16 |

The purchased category ids live in `_constants.SITES`. They are entitlement
config, not secrets, and the Categories endpoint returns them anyway; they serve
as a drift baseline.

## Architecture

One chain per market, five assets each, twenty-five in total. **One job, one
schedule** over all five markets. The markets share no edges, so the executor
runs them concurrently inside the single run; keeping them as separate assets is
what preserves per-market retry and names a failing market in the UI.

The trade-off of one job: a market that fails marks the whole run failed, though
the other four markets' assets still materialize because nothing depends on it.

```
nubimetrics_<site>_categories                        (16 rows, one call)
  -> nubimetrics_<site>_categories_file_s3
  -> nubimetrics_<site>_categories_snowflake          (append)

nubimetrics_<site>_sales_listings_file_s3             (fetch + stream to S3)
  -> nubimetrics_<site>_sales_listings_snowflake      (MERGE)
```

The listings fetch and its S3 write are **one** asset, not two. Splitting them
would mean returning a whole market-month through the IO manager, so it would be
held in the producing step, the pickle, the consuming step and the serialized
body at once. As one asset the fetch is a generator consumed straight into a
streaming upload: `_iter_category_month` yields page by page, `iter_sales_listings`
yields through it, and `_upload.upload_ndjson` writes each record out as it
arrives, so **memory is bounded by concurrency rather than by the row count** -
not by a single page. Concretely the ceiling is the queue (`RECORD_QUEUE_SIZE`,
four pages' worth) plus one in-flight response page per worker, so at
`MAX_CONCURRENT_CATEGORIES` (8) that is roughly twelve pages, flat however large
the month. `PAGE_SIZE` (300) and `MAX_PAGES_PER_CATEGORY` (500) permit 150,000
listings for a single category-month, so nothing in that path may accumulate. The entitlement chain keeps three assets:
it is 16 rows, and the listings asset needs its category ids.

The listings fan-out is driven by the **live** entitlement response, not the
configured list, so a category bought at the vendor is picked up without a code
change. The configured list is only the drift baseline.

```
sharkninja/nubimetrics/
|-- _constants.py     DOMAIN, tables, endpoints, SiteConfig x5, limits
|-- _client.py        throttle, retries, 403 handling, budget, pagination
|-- _api.py           the two endpoint calls, drift check, record shaping
|-- _snowflake.py     BaseClient subclass running the domain SQL
|-- assets/
|   |   |-- sites.py      build_assets_for_site() -> 5 assets
|-- sql/              create_tables, copy_categories, merge_sales_listings
|-- definitions.py    loops SITES -> 25 assets, 1 job, 1 daily schedule
```

## Cadence: monthly requests, daily schedule

The endpoint's `Date` parameter is **monthly**. It ignores the day component and
always aggregates by month; daily figures arrive nested in each listing's
`period` array rather than as separate responses. So a month is the unit of a
request, and every request is normalized to day one.

The schedule is nonetheless **daily**, because the vendor republishes the open
month every afternoon. Every run re-pulls the current, incomplete month in
full, and the MERGE makes that replace rather than accumulate.

The single job runs daily at **23:00 UTC** - about 20:00 ART, 19:00 EDT, and
04:30 IST the following day.

The hour matters. The vendor publishes the previous day's figures "every
afternoon", and they are Argentine, so a run before roughly 18:00-21:00 UTC
reads data a day staler than what exists. Measured at 08:44 UTC, the freshest
day present was D-2 rather than D-1. An earlier 03:00 UTC schedule
was midnight ART - before that day's publish - and would have been permanently
a day behind. 23:00 UTC is past it and still inside the same UTC day, so the
lookback arithmetic is unaffected.

**The schedule is enabled.** `_constants.SCHEDULES_ENABLED` is `True`, so
`env_id.default_schedule_status` decides - RUNNING in STG and PROD, STOPPED in
DEV. The flag exists only to hold a never-run module switched off, and all five
markets have since been materialized end to end.

No `dagster/concurrency_key` run tag. `ScheduleDefinition` rejects the
reserved `dagster/` prefix outright, and the reason for one is gone: it was
there to stop the two runs a partitioned schedule yielded per day from
overlapping, and a single unpartitioned run now covers both months. One daily
run cannot overlap itself while a run takes well under an hour. Within a run,
the five markets do run at once, at roughly one request a second each against a
documented 10/second burst.

**Unpartitioned.** Each run covers the month it falls in, plus the month
`LOOKBACK_DAYS` (3) earlier if that lands in a different one - so on days 1-3
the previous month gets one more pass, after which the vendor has finalized it
and it never changes again. `_api.months_to_fetch` is the single place that
decides, derived from the clock.

No partitions, deliberately. The schedule needs no month chosen for it, and a
month outside the clock's window is reached by configuring a range on the run
instead - see **Pulling a range of months** below. Partitioning would have
meant a partition set growing every month past what the vendor can serve, for a
history that is only reachable while the vendor opens a window.

Idempotency never depended on partitions: `report_month` is a column in the
MERGE key, so a run replaces exactly the months it fetched. Both months land in
one staged file - every record carries its own `report_month` - so one COPY and
one MERGE per market replace each month's rows separately.

Expressed as a lookback from the date rather than a day-of-month cutoff,
because that is what it means: the same arithmetic that finds the month
boundary decides whether to cross it, and nothing is hardcoded.

## Rate limits

The vendor documents burst 10/second and 30,000 requests/day, and caps error
responses at 5% of total requests. It sends **no** rate-limit headers, so all of
this is tracked client-side:

- A module-level throttle spaces calls 0.15s apart, about 6.7/second.
- `RunBudget` counts calls and raises at its ceiling. There is no default
  ceiling: each asset passes one explicitly, so two budgets in a market cannot
  silently double its allowance. `MAX_CALLS_PER_LISTINGS_RUN` is 2,500 and
  `MAX_CALLS_PER_CATEGORIES_RUN` is 10. Each budget covers one market for one
  materialization of that market's assets, and a lookback-window day is still a
  single run covering both months, so the worst case is five listings budgets
  plus five categories budgets: ~12,550 of the 30,000 cap. That leaves more than
  half the quota for retries - which consume it - and for an ad-hoc run the same
  day. Measured actual spend for a full five-market run: **747 calls**, so the
  ceilings are a guard rail, not a working limit.
- `RunBudget` also raises above a 5% error rate, once at least 20 attempts have
  been made so a single early failure cannot trip it. Errors are counted **per
  attempt**, retried ones included, because that is what the vendor counts: a
  retry is another request on their side and its 4xx is another error response.
  Counting only settled requests would understate the rate we present them by up
  to `MAX_RETRIES`, and the penalty for breaching is a block delivered as a 403 -
  indistinguishable from the IP allowlist rejection. A retry storm can therefore
  fail a run, which is intended: continuing would deepen a breach in progress.
  `requests_made` tracks settled requests separately for metadata.
  The guard is inert on the categories budget by design - its ceiling of 10 is
  below the 20-attempt floor, and a single-call endpoint has no meaningful rate.
- Backoff is exponential, capped, since there is no `Retry-After` to honor.

**`403` is deliberately not retried.** The vendor uses it for both the IP
allowlist and the daily cap; neither clears on a retry, and each wasted attempt
spends the 5% error budget. It raises `NubimetricsForbiddenError` naming the
allowlist as the first thing to check.

Cost per market per run is `categories x pages`: 16 calls when every category
fits on one page, plus one more per additional 300 listings. During the lookback
window the single daily run covers both months, so a market's budget has to hold
for two months of pages rather than one. Measured: the largest market spent 366
calls for one month, well inside the 2,500 ceiling.

A missed continuation token can never pass silently. `extract_page` returns the
vendor's own more-pages flag alongside the token rather than folding it in, so
three states are distinguishable:

- flag says more, no token found: **the asset fails** - the category-month is
  truncated, and an error log would not fail the step.
- no flag, page filled to exactly `PAGE_SIZE`: **warning** - very likely
  truncated, though a category whose count is an exact multiple of the page size
  looks identical. The only signal that warns rather than fails, because with
  around eighty category-months a run, failing on it would fail roughly a
  quarter of runs on legitimate data.
- flag says no more: clean end, no warning even on a full page.

Three further truncations also fail the asset rather than loading a partial
month: the vendor rejecting a continuation token with a `404` mid-category, an
empty page while it still reports more pages, and reaching the
`MAX_PAGES_PER_CATEGORY` cap. Failing is safe because the staged file is only
uploaded once the fetch generator is exhausted, so a raise part-way leaves no
S3 object and therefore no COPY and no MERGE.

**A month the vendor holds no data for answers `404`**, with the body
`{"Code":404,"Message":"Not found data: Month: {0}"}` - their own unformatted
placeholder. Observed live: the open month 404s on every category while the
previous month returns 200 for the same one. So 404 is an answer, not an error:
the paging loop reads it as an empty result, and it is excluded from the 5%
error tally. That exclusion is load-bearing - on the first days of a month
every category of the open month answers 404, roughly 10% of the run's calls,
which would otherwise trip the guard and fail every run in the lookback window.

A whole market-month of zero listings for a month that has already **closed**
raises: sixteen entitled categories with no sales at all is not credible, so the
likelier cause is that the envelope key is not one of `_RECORD_LIST_KEYS`. The
open month only warns, since it can genuinely be empty early on.

A month the vendor has dropped is refused before any call is spent.
`sites.resolve_months` validates a configured range - both ends present, in
order, parseable, and no longer than `_MAX_RANGE_MONTHS` - and with no range
configured the months come from `_api.months_to_fetch`, which derives them from
the clock. Nothing else reaches `iter_sales_listings`.

A month pulled from a range that comes back entirely empty **warns** rather than
raising, unlike a clock month. An old month can genuinely hold nothing, the
operator is watching the run, and failing the market would discard the other
months the same run loaded.

A listing with no usable id is **dropped and warned about**, since it cannot be
keyed. Above `MAX_BLANK_LISTING_ID_RATE` (1%) of a market-month the cause is
systemic - the id field is not named any casing `_api` reads - and the run
fails. Failing on a single bad listing would block every good row in the
market-month, and every retry would fail identically.

## Destination

Schema `NUBIMETRICS`.

### `NUBIMETRICS.CATEGORIES`

Append-only entitlement snapshot. Grain: one row per (site_id, category_id) per
run, distinguished by `_retrieved_at`. Take the latest `_retrieved_at` per site
for the current list. About 80 rows a day, so keeping every run is free and makes
an entitlement change auditable.

### `NUBIMETRICS.SALES_LISTINGS`

Grain and MERGE key: `(site_id, category_id, report_month, listing_id)`.

**The MERGE inserts and updates; it never deletes.** So the table is a union
over every run, not a snapshot of the latest one. A listing the vendor stops
returning - delisted, or dropped from a category - keeps its row, carrying the
`_retrieved_at` of the last run that saw it. Measured: a full five-market load
wrote 188,312 rows while the table held 188,313, the extra one being a single
MLA listing last seen four hours earlier.

That is deliberate. A listing that vanishes mid-month still had sales, and
deleting the row would lose them with no way to recover - the API cannot serve
the month again once it ages out. The cost is that a consumer wanting a true
snapshot has to filter on `_retrieved_at`, which is exactly why that column is
per-record rather than per-load. Any downstream model that treats the table as
current-state needs to say so explicitly.

Every documented DTO field is a typed column: `double?` becomes `FLOAT` (the
sample payload carries values like `10.917480037361383`, so a fixed scale would
truncate), `bool` becomes `BOOLEAN`, the rest `STRING`. Alongside them:

- `period VARIANT` - the nested array of days on which sales occurred. Days with
  no sales are absent, so it is shorter than the month.
- `json_data VARIANT` - the raw unmodified listing. Kept because the doc is dated
  19/Apr/22 and the API serves only two months, so a field the typed columns miss
  cannot be backfilled once those months pass.
- `_source_row NUMBER` - the row's position in the run that fetched it. Present
  only so the MERGE dedup has a real tiebreak: `_retrieved_at` is one value for
  the whole run, so ordering by it ties for every duplicate and Snowflake would
  pick arbitrarily. Later wins. Not meaningful for analysis.

Two traps worth knowing:

- The payload's `sellerId` is a **hashed third-party seller** - the competitor
  selling the listing, not SharkNinja's request `SellerId`, which is not stored
  per row. `sellerNickname` is **not** hashed.
- The payload key is `acceptsMercadopago`, lowercase p, while the DTO declares
  `AcceptsMercadoPago`. The load reads both spellings.

Stages and MERGE load buffers are named **per market**. The common helper issues
`CREATE OR REPLACE STAGE`, and the five markets run concurrently inside the
single job, so a shared name would let one market drop the stage another
market's COPY was still reading.

Both endpoints' responses are read under camelCase and PascalCase. The service is
a .NET application behind Azure API Management, whose default serializer emits
PascalCase; reading one casing would yield nothing and the resulting error would
blame the credentials for a key-naming problem.

The COPY into the load buffer matches columns to the SELECT **by position**.
`tests/unit/nubimetrics/test_snowflake.py::TestPositionalColumnAlignment` asserts
the alignment across all four lists, because reordering one without the others
would load values into the wrong columns and fail silently.

## S3 staging

`assets/_upload.py` owns both payload shapes and the run-scoped key. It is
module-local, mirroring meltwater's own `assets/_upload.py`. Only
`upload_json_array` would be shared with meltwater; the newline-delimited path,
the environment-scoped prefix and the per-market `scope` exist for this module's
five-market fan-out, so moving one function into `common/` would have meant
refactoring a live pipeline to serve a new one. Extract it when a second module
genuinely needs the streaming path.

- Entitlements go up as one JSON array (`upload_json_array`) - 16 rows.
- Listings stream as newline-delimited JSON (`upload_ndjson`), written to a
  temporary file one record at a time and uploaded with `upload_fileobj`, which
  multiparts. Peak memory is one record; peak **disk** is the whole file, and the
  largest market-month exceeds 270 MB, so five concurrent markets can exceed
  1.3 GB of ephemeral disk - worth checking against the container size. The
  temporary file is removed whether the upload succeeds, the upload fails, or
  **the source iterable raises part-way through**.

`STRIP_OUTER_ARRAY = TRUE` only strips an outer array, so it leaves
newline-delimited objects alone and one file format serves both shapes.

The run-timestamped key means every run writes a new file rather than
overwriting the previous one, which is what lets the append-only categories
COPY stay idempotent without `FORCE`.

### Publish timing varies by market

Measured at 13:33 UTC on the first of a month, freshest day present in each
market's `period` array for the month just closed:

| Market | Freshest day | Days present |
|---|---|---|
| MCO | month end | 31 |
| MLA | month end | 31 |
| MLC | month end | 31 |
| MLB | **month end - 1** | 30 |
| MLM | **month end - 1** | 30 |

So the vendor does not publish all five markets at once: at 13:33 UTC three had
closed the month and two were still a day behind. This is the concrete argument for
the 23:00 UTC schedule - an earlier run does not merely risk D-2, it reliably
gets a *different* freshness per market, which would make row counts
incomparable across markets for the same day.

It also means a per-market freshness check is more useful than a global one. The
daily re-pull of the open month corrects a lagging market on the next run, so
this needs no code; it is a fact to know when reading counts.

## Pulling a range of months

The listings assets take an optional month range, defaulting to the clock. Both
ends are inclusive and written as the first of the month:

```yaml
ops:
  nubimetrics_mla_sales_listings_file_s3:
    config:
      start_month: "2025-01-01"
      end_month: "2025-06-01"
```

One block per market, since asset config is per-op. The categories assets take
no range - entitlements are a current fact with no month attached - but the
listings assets depend on them, so they must already be materialized.

`_MAX_RANGE_MONTHS` (6) caps one run. The largest market measured 350 API calls
for a single month, so six months is about 2,100 against the 2,500
`MAX_CALLS_PER_LISTINGS_RUN` allows; a longer range would exhaust the budget
partway and leave the remaining months unloaded, so it is refused at launch.

A full 24-month history is therefore four runs of six months. Measured cost is
about 664 calls per month across all five markets, so roughly 4,000 calls per
block against the vendor's 30,000/day - about 16% of the cap with the daily run
alongside it. Blocks are independent: each month is MERGEd on its own key, so a
failed block is re-run on its own and a repeated one is a no-op.

## Known limitations

1. **History is only reachable while the vendor opens a window.** The API
   serves the current and previous calendar month by default. The vendor
   confirmed they can temporarily enable a 24-month rolling
   history on request, which is what `SalesListingsConfig` exists for. Note
   daily granularity only starts January 2025 - September to December 2024
   return monthly totals with an empty `period` array. There is no bulk, S3 or
   SFTP export; a range goes through the same endpoint.
2. **Traffic and funnel metrics are out of scope.** GDPM-10195 names this, and
   the DTO confirms the API does not expose them.
3. **Daily grain needs a downstream model.** This pipeline lands `period` as a
   VARIANT array. Flattening it to one row per listing per day is a dbt concern
   and is not yet built.

4. **The vendor's documentation is wrong in three places**, all confirmed live
   and all handled: the page size is 300 not 200; the payload key
   is `acceptsMercadopago` not `AcceptsMercadoPago`; and `offersFlex` /
   `offersFull` exist but are absent from the DTO. The raw `json_data` column is
   what caught the last of those, which is the argument for keeping it.
   `_client.extract_page` still accepts the shapes the doc implied as well as
   the real one - harmless, and cheap insurance against the vendor changing.

## Vendor-confirmed behaviour, and what it decided

| Behaviour | The vendor's answer | What the code does |
|---|---|---|
| Can a past day's figures change after we read them? | Yes, within the open month - Mercado Libre reports late-settling orders, so a daily update can revise an earlier day | Re-fetching the open month daily is required, not prudent: it is the only way to pick up a revised day |
| Are closed months revised? | No; once a month closes its history is immutable | A closed month is never re-read |
| When is a month complete? | The afternoon of the day after it closes, superseding the day-four figure in their documentation | `LOOKBACK_DAYS` is 3, so days 1-3 pull the previous month too. The 23:00 UTC day-1 run is already past that close, and the remaining days are margin against a late publish |
| Where do cancellations land? | On the day the cancellation took effect, not the original sale day | A late cancellation against a closed month lands in the later month, so the closed one still needs no re-read |
| Is the source IP allowlist active? | Yes, and the Dagster Cloud egress pool is on it | A 403 from a deployed run points at the daily cap, not the allowlist - the reverse of the local-development case |
| Is history available? | The current and previous month by default; a 24-month window can be enabled temporarily on request, with daily detail only from January 2025 | `SalesListingsConfig` takes a month range; see **Pulling a range of months** |

**Analytics trap, documented on the `period` column:** a day's
`cancellationsUnits` does not offset that same day's `salesUnits`. Net sales for
a single day is *not* `salesUnits - cancellationsUnits`; net out over a period.

## Standing assumptions

Two values are not derivable from anything the vendor has stated, so they are
set to the conservative reading:

- **The 30,000/day cap is treated as account-wide**, so the five per-market
  budgets sum to well under it. If it turns out to be per credential set, the
  ceilings can be raised.
- **The publish window is taken to be roughly 18:00-21:00 UTC**, inferred from
  "every afternoon" plus the vendor being Argentine. The schedule sits at 23:00
  UTC, comfortably past it. Measurement at 08:44 UTC saw D-2, which is
  consistent with that window but does not pin it.

`MIN_REQUEST_INTERVAL_SECONDS` (0.15) and `LOOKBACK_DAYS` (3) are both margins
under a documented vendor figure - 10 requests a second, and a month settling
the day after it closes - so each is the tighter of the two numbers.

## Verifying a live run in a new environment

The allowlist covers both the development address and the Dagster Cloud egress
pool, so this is a smoke test for a new deployment rather than a gate. In this
order:

1. Materialize one market's `nubimetrics_<site>_categories` alone. One API call,
   the cheapest possible live check. Confirm 16 ids and no drift in the asset's
   `entitlement_drift` metadata.
2. Check the pagination fields on a real response and simplify
   `_client.extract_page` to match.
3. Materialize that market's `nubimetrics_<site>_sales_listings_file_s3` -
   there is no `_sales_listings` asset, the fetch and the S3 write are fused -
   watching `api_calls_made` against `api_calls_remaining_in_run`.
4. Confirm `SALES_LISTINGS` row counts and that no typed column is unexpectedly
   all NULL, which would mean a DTO field name has changed. Compare against
   `json_data` where one is.
5. `SCHEDULES_ENABLED` is already `True`, so the schedule runs once the code
   location deploys. It is left in place as the switch to flip if the vendor
   ever pulls access again.
