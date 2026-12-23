"""Lightweight helpers for fetching only item IDs from TikTok list APIs."""

from __future__ import annotations

import dataclasses
import datetime
import time
from typing import Optional, Sequence

import dagster

from .. import constants as tiktok_constants
from . import utils
from .utils import (
    _derive_page_sizes,
    _fetch_page,
    _handle_page_fetch_error,
    _parse_page,
)


def fetch_video_ids(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
) -> list[str]:
    """Every video ID the video performance list endpoint reports."""

    end_date = datetime.datetime.utcnow().date()
    start_date = end_date - datetime.timedelta(days=179)
    params = utils.DownloadParams(
        uri="https://open-api.tiktokglobalshop.com/analytics/202509/shop_videos/performance",
        item_field="shop_videos",
        alternate_item_fields=("videos", "video_list"),
        file_prefix="_ids",
        extra_query={
            "shop_cipher": auth.shop_cipher,
            "start_date_ge": start_date.isoformat(),
            "end_date_lt": end_date.isoformat(),
            "page_size": "100",
            "currency": "USD",
        },
    )
    return _fetch_all_ids(context, auth, params, "video_id", "video")


def fetch_sku_ids(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    lookback_days: int = 179,
) -> list[str]:
    """Every SKU ID the SKU performance list endpoint reports."""

    end_date = datetime.datetime.utcnow().date()
    start_date = end_date - datetime.timedelta(days=lookback_days)
    params = utils.DownloadParams(
        uri="https://open-api.tiktokglobalshop.com/analytics/202509/shop_skus/performance",
        item_field="skus",
        alternate_item_fields=("sku_list", "sku_performance_list"),
        file_prefix="_ids",
        extra_query={
            "shop_cipher": auth.shop_cipher,
            "start_date_ge": start_date.isoformat(),
            "end_date_lt": end_date.isoformat(),
            "page_size": "100",
            "currency": "USD",
        },
    )
    return _fetch_all_ids(context, auth, params, "sku_id", "SKU")


def cap_discovered_ids(
    context: dagster.AssetExecutionContext,
    item_ids: list[str],
    label: str,
) -> list[str]:
    """Bounds the ids a first load takes from the catalogue endpoint.

    The backlog query caps in SQL, but needs a list table to narrow against.
    Without one the ids come from here instead, and a large shop reports six
    figures of them -- unnarrowed by the tier gate, so this carries its own
    cap rather than the backlog's. Truncating is recoverable: the detail load
    merges, and the backlog query puts never-fetched work first on the next
    run.
    """

    cap = tiktok_constants.DETAIL_DISCOVERY_MAX_ITEMS_PER_RUN
    if len(item_ids) <= cap:
        return item_ids
    context.log.warning(
        "No list history, so %s ids came from the catalogue endpoint: %s of "
        "them, capped at %s for this run. The remainder is collected once "
        "the list pipeline has written its table.",
        label,
        len(item_ids),
        cap,
    )
    return item_ids[:cap]


def _fetch_all_ids(
    context: dagster.AssetExecutionContext,
    auth: utils.ApiCredentials,
    params: utils.DownloadParams,
    id_field: str,
    label: str,
) -> list[str]:
    """Paginate through a list endpoint and return unique item IDs.

    Unlike the file-based download helpers this keeps results in memory and
    discards everything except the IDs. It carries the same mid-walk
    glitch-page guard. The walk only runs when there is no list history to
    narrow against, which is exactly when it decides how much of a catalogue
    gets seeded: a walk truncated by a glitch page under-fetches silently, and
    only the next run with a list table repairs it.
    """

    walk = _IdWalk(page_sizes=_derive_page_sizes(params))

    while True:
        try:
            data = _fetch_page(
                auth,
                params,
                walk.page_token,
                walk.page_sizes[walk.size_index],
            )
        except utils.TikTokAPIError as exc:
            walk.failures, walk.size_index = _handle_page_fetch_error(
                context,
                exc,
                walk.failures,
                walk.size_index,
                walk.page_sizes,
            )
            continue

        walk.failures = 0
        items, reported_total, next_page_token, _ = _parse_page(params, data)

        if walk.should_refetch(items, reported_total, next_page_token):
            wait_seconds = walk.begin_refetch()
            context.log.warning(
                "Glitch page while listing %s IDs after %s of %s; refetching "
                "the same page (retry %s of %s) in %s seconds.",
                label,
                len(walk.seen),
                walk.trusted_total,
                walk.refetches,
                tiktok_constants.GLITCH_PAGE_MAX_REFETCHES,
                wait_seconds,
            )
            time.sleep(wait_seconds)
            continue

        walk.refetches = 0
        walk.collect(items, id_field)

        if reported_total == 0 and walk.seen:
            context.log.warning(
                "Ignoring self-contradictory total_count=0 after %s %s IDs.",
                len(walk.seen),
                label,
            )
        elif reported_total is not None:
            walk.trusted_total = reported_total

        walk.page_token = next_page_token
        if not walk.page_token:
            break

    if walk.trusted_total is not None and len(walk.seen) < walk.trusted_total:
        # Kept rather than raised: TikTok may report the same record on more
        # than one page, so a shortfall is not by itself proof of truncation
        # once the glitch guard above has spent its refetches.
        context.log.warning(
            "%s ID walk collected %s unique IDs but the API reported "
            "total_count=%s; keeping the result.",
            label,
            len(walk.seen),
            walk.trusted_total,
        )

    context.log.info("Fetched %s unique %s IDs", len(walk.seen), label)
    return list(walk.seen)


@dataclasses.dataclass
class _IdWalk:
    """Mutable state of one ID-only pagination walk."""

    page_sizes: list[int]
    page_token: Optional[str] = None
    size_index: int = 0
    failures: int = 0
    trusted_total: Optional[int] = None
    refetches: int = 0
    seen: dict[str, None] = dataclasses.field(default_factory=dict)

    def should_refetch(
        self,
        items: Sequence[dict],
        reported_total: Optional[int],
        next_page_token: Optional[str],
    ) -> bool:
        """Whether this page is a glitch worth refetching on the same token."""

        return self.refetches < (
            tiktok_constants.GLITCH_PAGE_MAX_REFETCHES
        ) and utils.is_glitch_page(
            items,
            reported_total,
            next_page_token,
            collected=len(self.seen),
            trusted_total=self.trusted_total,
        )

    def begin_refetch(self) -> int:
        """Count one refetch and return how long to wait before it."""

        self.refetches += 1
        return min(
            tiktok_constants.GLITCH_PAGE_BACKOFF_CAP_SECONDS,
            2**self.refetches,
        )

    def collect(self, items: Sequence[dict], id_field: str) -> None:
        """Record the unique IDs carried by one page of items."""

        for item in items:
            item_id = str(item.get("id") or item.get(id_field) or "")
            if item_id:
                self.seen.setdefault(item_id)
