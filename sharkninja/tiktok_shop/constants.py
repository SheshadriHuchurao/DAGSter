"""Constants for the TikTok Shop project."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Final

from sharkninja.common import division

# This module defines configuration for each TikTok Shop brand.  The existing
# implementation only supported ``Ninja Kitchen``.  In order to add the
# ``Shark Home`` pipelines without duplicating the asset logic we model the
# per‑brand settings with small dataclasses and expose instances for each
# brand.  Assets consume a ``Constants`` instance so they can be reused for any
# shop.

# ``SCHEMA_NAME`` is retained for backwards compatibility with modules that
# import it directly (e.g., the custom Snowflake client).
SCHEMA_NAME: Final = "TIKTOK_SHOP_US_NINJA_KITCHEN"

# One schedule fire time per region (America/New_York). All of a shop's light
# jobs fire together at the region's time, and regions are staggered so token
# refreshes and queue pileups spread out. Jobs carry the ``tiktok_shop/shop``
# tag, but no per-shop concurrency limit is configured on the production
# deployment, so nothing here may assume the tag orders anything.
REGION_SCHEDULE_CRONS: Final = {
    "de": "0 3 * * *",
    "fr": "30 3 * * *",
    "es": "0 4 * * *",
    "it": "30 4 * * *",
    "us": "0 5 * * *",
    "uk": "0 6 * * *",
    "mx": "0 7 * * *",
    "pl": "30 7 * * *",
    "be": "0 8 * * *",
    "nl": "30 8 * * *",
}

# Overnight slot for the 202509 analytics LIST datasets, which run for hours
# on the largest storefronts. The 20-minute regional stagger is the point of
# the slot: TikTok's rate limit is shared by every shop in the app group, so
# firing every analytics job at once is what exhausts it. Only the list
# datasets take a slot -- their detail counterparts follow their own shop's
# list load instead of the clock (``definitions._build_detail_sensor``).
#
# A slot may not reuse a morning fire time either, so ``nl`` skips 03:00.
ANALYTICS_SCHEDULE_CRONS: Final = {
    "de": "0 0 * * *",
    "fr": "20 0 * * *",
    "es": "40 0 * * *",
    "it": "0 1 * * *",
    "us": "20 1 * * *",
    "uk": "40 1 * * *",
    "mx": "0 2 * * *",
    "pl": "20 2 * * *",
    "be": "40 2 * * *",
    "nl": "20 3 * * *",
}

# Tick interval for the list-load sensors that trigger the detail jobs. Two
# minutes of detection latency is noise against a list load measured in
# minutes, and the ~30-second default would have every sensor polling the
# event log constantly for an event that arrives once a night.
LIST_LOAD_SENSOR_INTERVAL_SECONDS: Final = 120

# Every list-then-detail pair, keyed detail -> list. A detail pipeline picks
# what to fetch by reading its list table (``_incremental``), so it is
# worthless until that list has loaded. This mapping is the single source of
# the pairing: ``assets.main`` validates a shop's footprint against it and
# ``definitions`` derives the load sensors from it, so the trigger and the
# dependency cannot drift apart.
#
# Despite its name it covers every list-then-detail pair, whichever endpoint
# family the pair belongs to.
ANALYTICS_LIST_FOR_DETAIL: Final = {
    "video_performance_detail": "video_performance",
    "sku_performance_detail": "sku_performance",
    "messages": "conversations",
}
ANALYTICS_DETAIL_DATASETS: Final = tuple(ANALYTICS_LIST_FOR_DETAIL)
# The 202509 analytics datasets specifically, spelled out rather than derived
# from the mapping above: these are what take the overnight slot, and
# deriving them would put the conversation list there too.
ANALYTICS_LIST_DATASETS: Final = ("video_performance", "sku_performance")
ANALYTICS_DATASETS: Final = ANALYTICS_LIST_DATASETS + (
    "video_performance_detail",
    "sku_performance_detail",
)

# Regional slot for the customer-service conversation list, as (minute, hour)
# in :data:`EXECUTION_TIMEZONE`. Separate from the morning and overnight
# slots because the list is neither light nor heavy in their sense: a fixed
# 51-page walk, cheap at any hour. Every minute here is :10 or :50, which no
# other slot uses. The high-volume storefronts below do not use these slots
# at all; they repeat on their own minute in UTC.
CONVERSATION_SCHEDULE_SLOTS: Final = {
    "de": (10, 9),
    "fr": (50, 9),
    "es": (10, 10),
    "it": (50, 10),
    "us": (10, 11),
    "uk": (50, 11),
    "mx": (10, 12),
    "pl": (50, 12),
    "be": (10, 13),
    "nl": (50, 13),
}

# How often, in hours, each busy storefront re-reads its conversation list.
# TikTok returns only the newest CONVERSATION_LIST_ROW_CAP (1,000), which on
# a busy shop can all be from the last few hours, so a once-a-day read would
# miss whatever dropped off the end. Each value is at most two-thirds of the
# shortest span the shop's 1,000 newest were measured to cover, so traffic
# can grow by half before anything is missed. es_ninja_kitchen is a
# precaution: its two walks would allow daily but fell 35% in a day, with a
# reconstructed low of 23 hours; return it to daily if four weeks never show
# coverage under 36 hours. Each value must divide 24 (evenly spaced reads),
# there is no default (a shop is added only with its own measurement), and a
# read is 51 calls, so N hours costs 51 * 24 / N calls a day plus the message
# re-reads. Shops not listed read once a day, in their region's slot.
CONVERSATION_REPEAT_HOURS_BY_SHOP: Final = {
    "us_ninja_kitchen": 1,
    "us_shark_home": 2,
    "us_shark_beauty": 3,
    "uk_ninja_kitchen": 3,
    "uk_shark_home": 1,
    "de_ninja_kitchen": 1,
    "de_shark_clean": 6,
    "es_ninja_kitchen": 12,
}

# Derived from the mapping, never listed separately, so a shop cannot repeat
# without its own measured cadence, and a shop given one always repeats.
HIGH_VOLUME_CONVERSATION_SHOPS: Final = frozenset(
    CONVERSATION_REPEAT_HOURS_BY_SHOP
)

# The timezone the high-volume repeats are scheduled in. Not
# :data:`EXECUTION_TIMEZONE`: a local timezone's clock change stretches or
# skips one gap by an hour, which would use up part of the margin each repeat
# is sized to leave (an hourly shop's gap would double). UTC has no clock
# change, so every gap is exactly the repeat and the margin is the one
# measured.
CONVERSATION_REPEAT_TIMEZONE: Final = "UTC"

# The minute each region's high-volume storefronts repeat on. No other
# schedule fires on these minutes, so a repeat cannot coincide with another
# job or another region at any hour, whatever timezone either is in. A region
# needs an entry here before any of its storefronts can repeat.
CONVERSATION_REPEAT_MINUTES: Final = {"us": 5, "uk": 35, "de": 25, "es": 15}


def schedule_cron(shop_label: str, dataset: str) -> str:
    """The cron a shop's dataset runs on, read in :func:`schedule_timezone`.

    Keyed on the shop rather than its region because one dataset's cadence
    is a property of the shop: the conversation list is capped rather than
    dated, so a storefront whose cap covers less than a day walks it more
    than once a day while its regional neighbours do not. Every other dataset
    takes its region's slot.

    A detail dataset has no cron and asking for one raises: it follows its
    list load (``definitions._build_detail_sensor``), and no fixed offset
    could stand in for that -- a full-sweep list run has been measured at
    anywhere from 8.7 to 786 minutes.
    """

    # A bare region would otherwise parse as a label and silently get the
    # once-daily conversation cron, which is the under-scheduling this
    # signature exists to prevent.
    if shop_label not in {f"{shop.region}_{shop.brand}" for shop in SHOPS}:
        raise ValueError(
            f"{shop_label!r} is not a storefront label; expected "
            "'{region}_{brand}' for a shop in SHOPS"
        )
    region = shop_label.split("_", 1)[0]
    if dataset in ANALYTICS_DETAIL_DATASETS:
        raise ValueError(
            f"{dataset} has no cron; it follows the load of "
            f"{ANALYTICS_LIST_FOR_DETAIL[dataset]} instead"
        )
    if dataset in ANALYTICS_LIST_DATASETS:
        return ANALYTICS_SCHEDULE_CRONS[region]
    if dataset == "conversations":
        return _conversation_cron(shop_label, region)
    return REGION_SCHEDULE_CRONS[region]


def schedule_timezone(shop_label: str, dataset: str, default: str) -> str:
    """The timezone a shop's dataset cron is read in.

    ``default`` for everything except a high-volume storefront's
    conversation repeats, which run in :data:`CONVERSATION_REPEAT_TIMEZONE`
    so a clock change cannot stretch one of their gaps.
    """

    if dataset == "conversations" and (
        shop_label in HIGH_VOLUME_CONVERSATION_SHOPS
    ):
        return CONVERSATION_REPEAT_TIMEZONE
    return default


def _conversation_cron(shop_label: str, region: str) -> str:
    """The region's conversation slot, or every few hours if busy.

    A busy storefront's repeats are read in
    :data:`CONVERSATION_REPEAT_TIMEZONE` (see :func:`schedule_timezone`).
    """

    if shop_label not in HIGH_VOLUME_CONVERSATION_SHOPS:
        minute, hour = CONVERSATION_SCHEDULE_SLOTS[region]
        return f"{minute} {hour} * * *"
    repeat_hours = CONVERSATION_REPEAT_HOURS_BY_SHOP[shop_label]
    if 24 % repeat_hours:
        raise ValueError(
            f"{shop_label} repeats every {repeat_hours}h, which does not "
            "divide 24; the walks would be unevenly spaced"
        )
    if region not in CONVERSATION_REPEAT_MINUTES:
        raise ValueError(
            f"{shop_label} repeats, but region {region!r} has no entry in "
            "CONVERSATION_REPEAT_MINUTES"
        )
    hours = range(0, 24, repeat_hours)
    return (
        f"{CONVERSATION_REPEAT_MINUTES[region]} "
        f"{','.join(str(h) for h in hours)} * * *"
    )


# How far behind the newest stored ``update_time`` an incremental orders or
# returns run restarts. Two effects have to fit inside the overlap: records
# updated while a multi-hour walk was in flight get a timestamp later than the
# watermark that walk produced, and TikTok documents that "update times may
# exceed the selected search range due to ongoing data refreshes". Three days
# is roughly 100x the longest observed orders walk, and re-read rows are
# merged on their key, so the overlap costs requests only. A run that finds a
# wider gap widens itself to close it rather than capping here.
TRANSACTIONAL_OVERLAP_DAYS: Final = 3

# Rolling window a scheduled performance run always refreshes, even when the
# table is already current. The endpoints restate a day's metrics as
# attribution settles, so recent days are re-fetched and merged rather than
# assumed final. A run that finds a wider gap widens itself to close it.
PERFORMANCE_LOOKBACK_DAYS: Final = 7
# The performance endpoints floor ``start_date_ge`` at roughly this many days
# before today. The floor cannot be worked around by requesting smaller
# chunks, so anything older is unreachable and Snowflake is the system of
# record beyond it. This is also the widest window a full sweep can request.
PERFORMANCE_MAX_HISTORY_DAYS: Final = 180

# Widest window the shop SKU performance list endpoint will serve: the ceiling
# a run is validated against and the window a first load takes, not the window
# every run requests -- a run downloads only the days its table is missing,
# which the name does not convey. The endpoint aggregates over the requested
# range, so it is fetched one day at a time and every row maps to one date.
#
# Sized to the API's rolling floor, not beyond it: the endpoint serves at
# most ~180 days, and every older day returns code 28001022 and is skipped.
# Measured 2026-09-10 against DATA_LAKE -- the widest history any shop held
# was exactly 180 distinct days (uk_shark_home), so a wider window only ever
# fetched rejections.
SKU_PERFORMANCE_FULL_REFRESH_LOOKBACK_DAYS: Final = (
    PERFORMANCE_MAX_HISTORY_DAYS
)
# ``sku_performance_detail`` fetches per-SKU detail one SKU at a time, with
# each call returning all daily intervals for that SKU across the window. The
# TikTok analytics API caps this per-call window near 180 days, so this stops
# one day short of the list window; a wider window only yields skipped
# "date out of range" SKUs.
SKU_PERFORMANCE_DETAIL_FULL_REFRESH_LOOKBACK_DAYS: Final = 179

# Widest window the video performance list endpoint will serve, matching the
# SKU list window and the same API-side rolling floor. As above, this is the
# ceiling and the first-load window. It is fetched one day at a time, and days
# before the shop began collecting analytics return code 28001022 and are
# skipped, so stored history is bounded by whichever is smaller: this window
# or the shop's available analytics history.
VIDEO_PERFORMANCE_FULL_REFRESH_LOOKBACK_DAYS: Final = (
    PERFORMANCE_MAX_HISTORY_DAYS
)
# Per-call window for the per-video performance detail endpoint, which returns
# every daily interval for a video in one response and caps that window near
# 180 days. Unlike the list windows this one is never narrowed: a run fetches
# fewer *items*, because a shorter window would replace a video's full record
# with less of it.
VIDEO_PERFORMANCE_DETAIL_FULL_REFRESH_LOOKBACK_DAYS: Final = 179

# The widest window the shop performance endpoint serves. One request at this
# width captures every day the *endpoint* holds -- but not every day the
# *table* holds, which is why the load merges rather than rebuilds. A shop
# with less history than this is clamped by the endpoint, which returns only
# the days it has.
#
# The floor is a rolling boundary the endpoint measures in the shop's own
# timezone, while this window is computed in UTC, so which day it lands on
# moves: the widest width that is accepted varies by one day. Crossing it
# rejects the whole request with code 28001022 rather than clamping, so this
# sits one day inside the widest width observed. Widening it to that width
# would make every run depend on the download's drop-oldest-day retry
# whenever the boundary sat lower.
SHOP_PERFORMANCE_HISTORY_DAYS: Final = 364

# How far back the customer service performance endpoint serves. Roughly 88
# days: crossing the floor rejects the whole request with code 45101001 rather
# than clamping to the days that exist. This sits one day inside the widest
# width accepted, for the same reason the shop performance constant does --
# the floor is a rolling boundary, so the widest accepted width moves by a
# day and a value sitting exactly on it fails on the days it sits lower.
#
# Every run sweeps the whole width rather than a recent slice. The metrics
# settle at different speeds and ``satisfaction_percentage`` never fully
# settles at all, so a day fetched once is not final; and sweeping the width
# means the first run needs no separate backfill and a missed night repairs
# itself. At one request per day this is 87 calls per shop per night, which is
# a fraction of the per-app daily quota.
CUSTOMER_SERVICE_HISTORY_DAYS: Final = 87

# Largest page each customer-service conversation endpoint accepts; one more
# is rejected with code 36009004 rather than clamped.
CONVERSATION_PAGE_SIZE: Final = 20
MESSAGE_PAGE_SIZE: Final = 10

# Rows the conversation list serves before it stops, however many
# conversations the shop holds. Nothing reaches past it: the endpoint takes
# no date parameter, drops unknown query parameters rather than rejecting
# them, and ignores ``sort_order``, so a walk that returns this many rows may
# be hiding older conversations. The download warns when a walk suggests it
# is; see ``_conversation_download``.
CONVERSATION_LIST_ROW_CAP: Final = 1_000

# Same-token refetch policy for mid-walk glitch pages: a success payload with
# no items, ``total_count=0``, and no ``next_page_token`` while the trusted
# total from earlier pages proves records remain. Such a page is refetched
# with the same page token up to this many consecutive times; once exhausted
# the page is accepted, ending the walk, and the shortfall is logged.
GLITCH_PAGE_MAX_REFETCHES: Final = 5
# Each refetch waits ``2 ** attempt`` seconds, capped at this value.
GLITCH_PAGE_BACKOFF_CAP_SECONDS: Final = 30

# Minimum spacing between requests to the per-item detail endpoints, which are
# the only ones TikTok throttles. 2.2222s is 0.45 req/s: measured against a
# quiet shard, 0.5 req/s held at 7.5% throttled and 1.0 req/s hit 100% -- a
# cliff rather than a slope.
DETAIL_REQUEST_DELAY_SECONDS: Final = 2.2222
# Minimum spacing for every other endpoint. The paginated lists and funnels,
# orders, products and returns have never returned 429 / 36009002, including
# in thirteen-hour prod runs taken while the detail endpoint on the same app
# was throttling, so they are not paced at the detail rate.
#
# 0.2 rather than the 0.1 a single shared limiter paces everything at. That
# 0.1 is what the throttling-free runs above were measured under, so it is
# the better-evidenced number in isolation -- but the quota is metered across
# the app group, and the bulk endpoints carry the volume (~1,600 list calls a
# shop a night against ~3,700 detail calls). Headroom on the bulk endpoints
# is not proof their requests cost the detail endpoint nothing, so the extra
# margin stays until something measures that directly. The extra 0.1s costs
# about two and a half minutes on the largest list run.
BULK_REQUEST_DELAY_SECONDS: Final = 0.2

# Consecutive API-level failures tolerated before a download gives up. A
# paginated walk and a per-item detail fetch share this budget so a
# throttling burst that one survives cannot kill the other.
API_ERROR_MAX_RETRIES: Final = 5
# Ceiling on the wait between throttled retries, and the point the doubling
# stops. TikTok's guidance is to honour ``Retry-After`` when the response
# carries one and otherwise back off exponentially with jitter; this bounds
# that second case. It is a cap, not a flat fallback -- a flat 60s would beat
# every step of the ladder (2, 4, 8, 16, 32) and the doubling would never
# happen.
RATE_LIMIT_BACKOFF_CAP_SECONDS: Final = 60.0

# Share of a wait that is randomised. Workers released by one cooldown would
# otherwise resume in lockstep and rebuild the burst that caused it.
RATE_LIMIT_JITTER_FRACTION: Final = 0.25
# Retries for a one-off per-item detail failure (5xx, upstream timeout).
# Deliberately shorter than the shared budget above: one bad item must not
# hold up the worker pool.
DETAIL_ITEM_MAX_RETRIES: Final = 3

# Settling delay before a detail item is refetched: an item requalifies once
# its own detail row is older than its latest activity plus these days, which
# covers the period TikTok restates as attribution settles. Applied per item,
# not as a window over the list table -- a missed run catches up item by item,
# and anything never fetched qualifies regardless of its age.
DETAIL_ACTIVE_ITEM_DAYS: Final = 3

# How far back a detail run scans its list table for items that have been
# active at all. Everything inside this horizon is a candidate; the settling
# delay above and, where a pipeline has one, the tier gate decide which of
# them are actually owed a call. Matched to the per-call detail window rather
# than the 180-day list window, since an item whose only activity predates
# what a detail call can return would cost a request that comes back empty.
DETAIL_BACKLOG_HORIZON_DAYS: Final = PERFORMANCE_MAX_HISTORY_DAYS - 1

# Rolling window the list pipelines always refresh, even when the table is
# already current, for the same restatement reason.
LIST_REFRESH_DAYS: Final = 7

# Most items one detail run will fetch. The detail endpoints cost one request
# per item against a quota shared by every shop in the app group, and asking
# for a whole catalogue at once -- 147,195 videos on the largest storefront --
# is what exhausts it.
#
# The tier gate bounds ordinary runs (~3,700 items a night), so this is a
# ceiling against a pathological backlog rather than a tuning knob, and it
# covers the two paths the gate does not: ``sku_performance_detail`` passes no
# tier, and a first-ever run has no list table to gate against. Set high
# deliberately -- at 25,000 several storefronts hit it nightly, silently
# truncating backlogs instead of bounding runs.
DETAIL_MAX_ITEMS_PER_RUN: Final = 250_000

# Most items the API-discovery fallback will fetch, used when a detail run
# finds no list table to narrow against. Sized to the overnight slot rather
# than to a catalogue: at DETAIL_REQUEST_DELAY_SECONDS this is under three
# hours, which is the narrowest gap between a shop's overnight start and its
# morning slot (00:00 against 03:00).
#
# Separate from DETAIL_MAX_ITEMS_PER_RUN because the two bound different
# things. That one is a ceiling over a backlog the tier gate has already
# narrowed to a few thousand, so it binds only on a pathological run. This
# one bounds a walk of the whole catalogue -- 147,195 videos on the largest
# storefront -- which no gate has touched, so a cap above that size would not
# bind at all and the fallback would reissue the exact request volume the
# incremental refresh exists to remove.
#
# Truncating is safe: the detail load merges, so a partial seed keeps what it
# fetched, and the next run with a list table selects the rest through the
# backlog query, which puts never-fetched work first.
DETAIL_DISCOVERY_MAX_ITEMS_PER_RUN: Final = 4_800

# Most conversations one messages run will walk. The gate normally selects a
# few hundred -- only conversations whose newest message is not stored yet --
# so this bounds a pathological backlog rather than tuning ordinary runs. A
# first load selects every conversation the list holds, up to the list's
# 1,000-row cap, so the bound sits well above that.
MESSAGE_THREADS_MAX_PER_RUN: Final = 5_000

# The nightly video-detail tier gate: an item earns a call when it sold
# anything, or drew more than this many views, across the newest
# ``VIDEO_DETAIL_TIER_WINDOW_DAYS`` the list table holds. The ~88% of active
# videos below it have a median click-through rate of 0.00% in every one of
# the 21 storefronts live when it was measured, so they buy nothing for the
# requests they cost.
VIDEO_DETAIL_TIER_MIN_VIEWS: Final = 100

# Days of list history the gate scores, counted inclusively from the newest day
# the list table holds rather than from today: TikTok settles analytics one to
# two days behind, so a window measured from today is shorter than it reads and
# empties entirely once the lag exceeds it.
#
# Two, not ``DETAIL_ACTIVE_ITEM_DAYS``, is deliberate -- three would widen the
# nightly selection by around 40% at the lowest-value end of the distribution.
VIDEO_DETAIL_TIER_WINDOW_DAYS: Final = 2

# Items handed to the detail thread pool at a time. Large enough never to
# starve the pool, which runs at most a handful of workers behind a shared
# rate limiter, and small enough that the per-future bookkeeping a batch costs
# does not scale with DETAIL_MAX_ITEMS_PER_RUN.
DETAIL_SUBMISSION_WINDOW: Final = 2_000

# Share of a detail run's items that may fail before the API is treated as
# degraded and the run stops early. Only items that should have returned data
# and did not are counted -- items skipped because they are newer than the
# requested window, or no longer exist, are expected and excluded. Stopping
# does not fail the asset: the load merges on the item id, so an unfetched
# item keeps its row and is selected again next run. Only a run that retrieves
# nothing at all fails.
DETAIL_MAX_MISSING_RATIO: Final = 0.10

# Floor under the share above, because a proportion says nothing about a small
# batch -- and the incremental refresh makes small batches ordinary. Ten
# percent of anything under ten items rounds to zero, so one bad item would
# stop the run, and it would head the next run too (a failure earns no detail
# row, and never-fetched items are ordered first). Two is the widest floor that
# still leaves the share to decide from twenty items up.
DETAIL_MIN_FAILURE_BUDGET: Final = 2

# Throttled items in a row that mean the shared quota is gone rather than those
# particular items being slow. The ratio above cannot catch that on a large
# batch: a throttled item spends ``API_ERROR_MAX_RETRIES`` waits of up to a
# minute before it counts at all, so ten percent of a large run is days of wall
# clock, long past the overnight slot.
#
# Only throttling counts; anything else, success or skip, ends a streak.
# Counting per-item timeouts (HTTP 504, code 36009007) here would deadlock the
# backlog: an item that always times out never earns a detail row, so it stays
# in the never-fetched tier that is ordered first and would stop every run.
DETAIL_MAX_CONSECUTIVE_THROTTLES: Final = 10

# Non-retryable codes about one conversation, not the whole request: that
# conversation is skipped. Any other non-retryable code fails the run.
MESSAGE_SKIPPABLE_CODES: Final = frozenset({45101001})

# Dataset footprint. A shop's ``datasets`` tuple is the single declaration
# of what it ingests: every asset, job, and schedule derives from it, so
# adding a storefront is a config change only. Every storefront carries the
# same footprint; a per-shop override is a deliberate act and tests pin the
# uniformity.
#
# Footprint answers *what a shop ingests*. It is not the same question as
# *which app signs a dataset*, which :data:`CX_DATASETS` answers and which is
# the axis that actually varies: each storefront holds two TikTok app
# registrations, and a token is only valid for the app that issued it. A
# dataset listed in ``CX_DATASETS`` is signed with the CX app, everything else
# with the original one. The tuple builds the CX token asset and names and
# tags the dataset's job and table; the dataset's own files asset still has to
# read that token and the CX credentials, and
# ``test_cx_datasets_depend_on_the_cx_access_token`` fails if it does not.
#
# Every storefront holds both registrations, so the footprint no longer varies
# by shop; only the signing app does.
CORE_DATASETS: Final = (
    "orders",
    "products",
    "returns",
    "product_performance_funnel",
    "video_performance_funnel",
    "video_performance",
    "video_performance_detail",
    "sku_performance",
    "sku_performance_detail",
    "shop_performance_202609",
    "customer_service_performance_202407",
    "conversations",
    "messages",
)

# Datasets loaded by merging a rolling window into the existing table instead
# of rebuilding it. Their endpoints only reach back a fixed window -- see
# ``PERFORMANCE_MAX_HISTORY_DAYS``, ``SHOP_PERFORMANCE_HISTORY_DAYS`` and
# ``CUSTOMER_SERVICE_HISTORY_DAYS`` -- so
# a full rebuild would discard every row older than it once the table outlives
# that window. The dated performance datasets size their window from the
# newest day already stored; shop performance and customer service
# performance always request their endpoint's full width. The detail datasets,
# conversations and messages merge too, but have no window, so are not listed.
MERGE_DATASETS: Final = (
    "product_performance_funnel",
    "video_performance_funnel",
    "shop_performance_202609",
    "customer_service_performance_202407",
)

# Datasets served by the shop's second, CX app rather than its original one.
# A token belongs to the app that issued it, so these datasets take their own
# access-token asset and their own credential set (``Constants.env_cx``).
CX_DATASETS: Final = (
    "shop_performance_202609",
    "customer_service_performance_202407",
    "conversations",
    "messages",
)

# Which app a dataset belongs to, as it appears in job and schedule names and
# in the ``tiktok_shop/app`` run tag. A CX job carries a ``_cx`` suffix so the
# two streams are distinguishable at a glance, and both are tagged so either
# can be filtered. Derived from :data:`CX_DATASETS` rather than listed
# separately, so a customer-service endpoint joining that tuple is named and
# tagged for free.
CX_APP_LABEL: Final = "cx"
D2C_APP_LABEL: Final = "d2c"


def app_label(dataset: str) -> str:
    """``"cx"`` for a dataset the CX app serves, ``"d2c"`` otherwise."""

    return CX_APP_LABEL if dataset in CX_DATASETS else D2C_APP_LABEL


# A dataset named for the API version it reads, e.g. ``shop_performance_202609``.
_API_VERSION_SUFFIX: Final = re.compile(r"_\d{6}$")


def _table_stem(dataset: str) -> str:
    """The table's name within its schema, without the schema prefix.

    A CX dataset takes ``_CX`` and **drops the API version**: the version was
    only ever there to avoid colliding with the retired ``SHOP_PERFORMANCE``
    table, which ``_CX`` already does, so carrying both would name the table
    twice for one reason. It also means the next endpoint version can be
    ingested into the same table instead of forcing a new one and a migration
    of every dbt model reading it -- the version belongs to the request, not
    to the data.

    Everything else keeps the dataset name as-is. The stage takes this same
    stem plus ``_STAGE``, so the two never drift.
    """

    if dataset in CX_DATASETS:
        return f"{_API_VERSION_SUFFIX.sub('', dataset).upper()}_CX"
    return dataset.upper()


def job_name_end(dataset: str) -> str:
    """The job-name ending for a dataset, carrying ``_cx`` where it applies.

    Derived from :func:`_table_stem`, so a job and the table it writes carry
    the same name: a CX dataset takes ``_cx`` and **drops the API version**,
    everything else keeps the dataset name as it stands. Deriving rather than
    composing the two separately is what stops the job and the table drifting
    apart as endpoints are versioned.
    """

    return f"{_table_stem(dataset).lower()}_job"


def payload_column(dataset: str) -> str:
    """The VARIANT column holding one dataset's payload.

    Derived from the table's own name rather than the dataset key, so the
    two can never disagree: ``SHOP_PERFORMANCE_CX`` holds
    ``shop_performance_cx_data``.

    Only the CX datasets use this. The older datasets carry hand-written
    column names that predate the rule and are singular where the table is
    plural (``ORDERS`` holds ``order_data``), so deriving theirs would rename
    live columns for no reason.
    """

    return f"{_table_stem(dataset).lower()}_data"


@dataclass(frozen=True)
class TableConfig:
    """Configuration for a Snowflake table and its staging resources."""

    table: str
    stage: str
    s3_prefix: str
    local_dir: str


@dataclass(frozen=True)
class EnvVars:
    """Environment variable names used by the project."""

    app_key: str = "TIKTOK_SHOP_NINJA_KITCHEN_API_KEY"
    app_secret: str = "TIKTOK_SHOP_NINJA_KITCHEN_API_SECRET"
    refresh_token: str = "TIKTOK_SHOP_NINJA_KITCHEN_REFRESH_TOKEN"
    shop_cipher: str = "TIKTOK_SHOP_NINJA_KITCHEN_SHOP_CIPHER"
    shop_id: str = "TIKTOK_SHOP_NINJA_KITCHEN_SHOP_ID"
    s3_bucket: str = "AWS_S3_BUCKET_NAME"

    @classmethod
    def for_shop(cls, brand: str, region: str) -> "EnvVars":
        """The standard variable names for a ``{BRAND}_{REGION}`` storefront.

        Every storefront added since the UK launch follows
        ``TIKTOK_SHOP_{BRAND}_{REGION}_{CREDENTIAL}``; only the two original
        US shops predate the pattern and keep explicit names.
        """

        prefix = f"TIKTOK_SHOP_{brand.upper()}_{region.upper()}"
        return cls(
            app_key=f"{prefix}_API_KEY",
            app_secret=f"{prefix}_API_SECRET",
            refresh_token=f"{prefix}_REFRESH_TOKEN",
            shop_cipher=f"{prefix}_SHOP_CIPHER",
            shop_id=f"{prefix}_SHOP_ID",
        )

    @classmethod
    def for_shop_cx(cls, brand: str, region: str) -> "EnvVars":
        """The CX app's variable names for a ``{BRAND}_{REGION}`` storefront.

        Every storefront holds two app registrations. The original serves
        the transactional and analytics datasets; the CX app serves
        :data:`CX_DATASETS`: shop performance and the customer-service
        endpoints.

        An access token belongs to the app that issued it, so the two sets
        are never interchangeable: signing a CX dataset with the original
        app's secret is rejected, and the reverse is equally wrong.

        The ``_CX`` suffix is the only difference between the two namings,
        and it applies to every shop -- including the two original US
        storefronts, whose CX variables carry the region their older ones
        omit, because the CX apps were provisioned after that standard
        settled.
        """

        prefix = f"TIKTOK_SHOP_{brand.upper()}_{region.upper()}"
        return cls(
            app_key=f"{prefix}_API_KEY_CX",
            app_secret=f"{prefix}_API_SECRET_CX",
            refresh_token=f"{prefix}_REFRESH_TOKEN_CX",
            shop_cipher=f"{prefix}_SHOP_CIPHER_CX",
            shop_id=f"{prefix}_SHOP_ID_CX",
        )


@dataclass(frozen=True)
class Constants:
    """Project level constants for a specific shop."""

    group_name: str
    region: str
    brand: str
    env: EnvVars
    env_cx: EnvVars
    datasets: tuple[str, ...]
    tables: dict[str, TableConfig]


def _make_constants(
    env: EnvVars,
    *,
    region: str,
    brand: str,
    datasets: tuple[str, ...] = CORE_DATASETS,
) -> Constants:
    """Constants for one storefront, with names derived from region and brand.

    Every name follows the fresh-start standard: Snowflake schema
    ``TIKTOK_SHOP_{REGION}_{BRAND}``, dataset-named tables, ``{DATASET}_STAGE``
    stages, and ``tiktok_shop/{region}/{brand}/{dataset}`` S3 prefixes (the
    upload layer prepends the deployment environment). ``datasets`` declares
    the shop's ingestion footprint; assets, jobs, and schedules derive from
    it.
    """

    schema_name = f"TIKTOK_SHOP_{region.upper()}_{brand.upper()}"
    prefix = f"tiktok_shop/{region}/{brand}"
    local_prefix = f"tiktok_shop_{region}_{brand}"

    tables = {
        dataset: TableConfig(
            table=f"{schema_name}.{_table_stem(dataset)}",
            stage=f"{schema_name}.{_table_stem(dataset)}_STAGE",
            s3_prefix=f"{prefix}/{dataset}",
            local_dir=f"{local_prefix}_{dataset}",
        )
        for dataset in CORE_DATASETS
    }
    return Constants(
        group_name="tiktok_shop",
        region=region,
        brand=brand,
        env=env,
        env_cx=EnvVars.for_shop_cx(brand, region),
        datasets=datasets,
        tables=tables,
    )


NINJA_KITCHEN: Final = _make_constants(
    EnvVars(),
    region="us",
    brand="ninja_kitchen",
)

NINJA_KITCHEN_UK: Final = _make_constants(
    EnvVars.for_shop("ninja_kitchen", "uk"),
    region="uk",
    brand="ninja_kitchen",
)

SHARK_HOME: Final = _make_constants(
    EnvVars(
        app_key="TIKTOK_SHOP_SHARK_HOME_API_KEY",
        app_secret="TIKTOK_SHOP_SHARK_HOME_API_SECRET",
        refresh_token="TIKTOK_SHOP_SHARK_HOME_REFRESH_TOKEN",
        shop_cipher="TIKTOK_SHOP_SHARK_HOME_SHOP_CIPHER",
        shop_id="TIKTOK_SHOP_SHARK_HOME_SHOP_ID",
    ),
    region="us",
    brand="shark_home",
)

SHARK_HOME_UK: Final = _make_constants(
    EnvVars.for_shop("shark_home", "uk"),
    region="uk",
    brand="shark_home",
)

SHARK_BEAUTY_US: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "us"),
    region="us",
    brand="shark_beauty",
)

SHARK_BEAUTY_UK: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "uk"),
    region="uk",
    brand="shark_beauty",
)

# ── Germany (DE) ──────────────────────────────────────────────────────────
NINJA_KITCHEN_DE: Final = _make_constants(
    EnvVars.for_shop("ninja_kitchen", "de"),
    region="de",
    brand="ninja_kitchen",
)

SHARK_CLEAN_DE: Final = _make_constants(
    EnvVars.for_shop("shark_clean", "de"),
    region="de",
    brand="shark_clean",
)

SHARK_BEAUTY_DE: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "de"),
    region="de",
    brand="shark_beauty",
)

# ── France (FR) ───────────────────────────────────────────────────────────
NINJA_KITCHEN_FR: Final = _make_constants(
    EnvVars.for_shop("ninja_kitchen", "fr"),
    region="fr",
    brand="ninja_kitchen",
)

SHARK_BEAUTY_FR: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "fr"),
    region="fr",
    brand="shark_beauty",
)

SHARK_HOME_FR: Final = _make_constants(
    EnvVars.for_shop("shark_home", "fr"),
    region="fr",
    brand="shark_home",
)

# ── Spain (ES) ────────────────────────────────────────────────────────────
NINJA_KITCHEN_ES: Final = _make_constants(
    EnvVars.for_shop("ninja_kitchen", "es"),
    region="es",
    brand="ninja_kitchen",
)

SHARK_BEAUTY_ES: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "es"),
    region="es",
    brand="shark_beauty",
)

SHARK_HOME_ES: Final = _make_constants(
    EnvVars.for_shop("shark_home", "es"),
    region="es",
    brand="shark_home",
)

# ── Italy (IT) ────────────────────────────────────────────────────────────
NINJA_KITCHEN_IT: Final = _make_constants(
    EnvVars.for_shop("ninja_kitchen", "it"),
    region="it",
    brand="ninja_kitchen",
)

SHARK_CLEAN_IT: Final = _make_constants(
    EnvVars.for_shop("shark_clean", "it"),
    region="it",
    brand="shark_clean",
)

SHARK_BEAUTY_IT: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "it"),
    region="it",
    brand="shark_beauty",
)

# ── Mexico (MX) ───────────────────────────────────────────────────────────
NINJA_KITCHEN_MX: Final = _make_constants(
    EnvVars.for_shop("ninja_kitchen", "mx"),
    region="mx",
    brand="ninja_kitchen",
)

SHARK_HOME_MX: Final = _make_constants(
    EnvVars.for_shop("shark_home", "mx"),
    region="mx",
    brand="shark_home",
)

SHARK_BEAUTY_MX: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "mx"),
    region="mx",
    brand="shark_beauty",
)

# ── Poland (PL) ───────────────────────────────────────────────────────────
NINJA_KITCHEN_PL: Final = _make_constants(
    EnvVars.for_shop("ninja_kitchen", "pl"),
    region="pl",
    brand="ninja_kitchen",
)

SHARK_CLEAN_PL: Final = _make_constants(
    EnvVars.for_shop("shark_clean", "pl"),
    region="pl",
    brand="shark_clean",
)

SHARK_BEAUTY_PL: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "pl"),
    region="pl",
    brand="shark_beauty",
)

# ── Belgium (BE) ──────────────────────────────────────────────────────────
NINJA_KITCHEN_BE: Final = _make_constants(
    EnvVars.for_shop("ninja_kitchen", "be"),
    region="be",
    brand="ninja_kitchen",
)

SHARK_HOME_BE: Final = _make_constants(
    EnvVars.for_shop("shark_home", "be"),
    region="be",
    brand="shark_home",
)

SHARK_BEAUTY_BE: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "be"),
    region="be",
    brand="shark_beauty",
)

# ── Netherlands (NL) ──────────────────────────────────────────────────────
NINJA_KITCHEN_NL: Final = _make_constants(
    EnvVars.for_shop("ninja_kitchen", "nl"),
    region="nl",
    brand="ninja_kitchen",
)

SHARK_HOME_NL: Final = _make_constants(
    EnvVars.for_shop("shark_home", "nl"),
    region="nl",
    brand="shark_home",
)

SHARK_BEAUTY_NL: Final = _make_constants(
    EnvVars.for_shop("shark_beauty", "nl"),
    region="nl",
    brand="shark_beauty",
)

# ``CONSTANTS`` retains the original single-shop behaviour (Ninja Kitchen) for
# backwards compatibility with existing imports.
CONSTANTS: Final = NINJA_KITCHEN

# Convenience aliases that existing code relies on.  These reference the Ninja
# Kitchen configuration but allow the rest of the project to remain unchanged.
ENV: Final = CONSTANTS.env
GROUP_NAME: Final = CONSTANTS.group_name
# The domain name used by the shared job factory for job-name prefixes and
# the ``domain`` run tag.
DOMAIN: Final = division.DomainName(GROUP_NAME)
TABLE_NAME: Final = CONSTANTS.tables["orders"].table
PRODUCT_TABLE_NAME: Final = CONSTANTS.tables["products"].table
STAGE_NAME: Final = CONSTANTS.tables["orders"].stage
PRODUCT_STAGE_NAME: Final = CONSTANTS.tables["products"].stage
S3_PREFIX: Final = CONSTANTS.tables["orders"].s3_prefix
PRODUCT_S3_PREFIX: Final = CONSTANTS.tables["products"].s3_prefix
LOCAL_DIR: Final = CONSTANTS.tables["orders"].local_dir
PRODUCT_LOCAL_DIR: Final = CONSTANTS.tables["products"].local_dir

# All shop configurations for iteration in other modules.
SHOPS: Final = [
    NINJA_KITCHEN,
    NINJA_KITCHEN_UK,
    SHARK_HOME,
    SHARK_HOME_UK,
    SHARK_BEAUTY_US,
    SHARK_BEAUTY_UK,
    NINJA_KITCHEN_DE,
    SHARK_CLEAN_DE,
    SHARK_BEAUTY_DE,
    NINJA_KITCHEN_FR,
    SHARK_BEAUTY_FR,
    SHARK_HOME_FR,
    NINJA_KITCHEN_ES,
    SHARK_BEAUTY_ES,
    SHARK_HOME_ES,
    NINJA_KITCHEN_IT,
    SHARK_CLEAN_IT,
    SHARK_BEAUTY_IT,
    NINJA_KITCHEN_MX,
    SHARK_HOME_MX,
    SHARK_BEAUTY_MX,
    NINJA_KITCHEN_PL,
    SHARK_CLEAN_PL,
    SHARK_BEAUTY_PL,
    NINJA_KITCHEN_BE,
    SHARK_HOME_BE,
    SHARK_BEAUTY_BE,
    NINJA_KITCHEN_NL,
    SHARK_HOME_NL,
    SHARK_BEAUTY_NL,
]
