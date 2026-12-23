"""Structural invariants of the TikTok Shop Dagster definitions.

These lock in the repository's review rules so regressions fail CI instead
of relying on reviewer attention: every registered asset is covered by at
least one job, every job carries the domain and per-shop concurrency tags,
every job has exactly one trigger, and every schedule and sensor respects the
environment's default status.
"""

from __future__ import annotations

import re
from typing import Any

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.tiktok_shop import constants as tiktok_constants
from sharkninja.tiktok_shop import definitions
from sharkninja.tiktok_shop.assets import _transactional_assets
from sharkninja.tiktok_shop.assets import main as main_assets

# Every tiktok_shop asset is a plain AssetsDefinition; the loader's wider
# union is narrowed once here and the assumption is verified below.
_ASSET_DEFS = [
    asset
    for asset in definitions.all_assets
    if isinstance(asset, dagster.AssetsDefinition)
]
_ALL_ASSET_KEYS = {key for asset in _ASSET_DEFS for key in asset.keys}
_COVERED_ASSET_KEYS: set[dagster.AssetKey] = set()
for _job in definitions.jobs:
    _COVERED_ASSET_KEYS |= set(_job.selection.resolve(_ASSET_DEFS))


def _analytics_shops() -> list[tiktok_constants.Constants]:
    """Shops that carry the 202509 analytics footprint.

    Every storefront does today. The helper is kept rather than inlined
    because the invariants that use it are about the analytics pipelines
    specifically, and a shop losing those datasets should narrow this list
    rather than silently weaken those assertions.
    """

    return [
        shop
        for shop in definitions.constants.SHOPS
        if set(shop.datasets) & set(tiktok_constants.ANALYTICS_DATASETS)
    ]


def test_every_shop_runs_the_analytics_footprint() -> None:
    """The counterpart to ``_analytics_shops``: nothing is excluded.

    Narrowing an invariant to the analytics shops is only safe while the set
    excluded from it is known. GDPM-11071 established that every storefront
    holds both apps, so that set is empty -- and a shop quietly losing its
    analytics datasets fails here rather than silently shrinking the reach of
    every invariant built on the helper.
    """

    excluded = [
        f"{shop.region}_{shop.brand}"
        for shop in definitions.constants.SHOPS
        if not set(shop.datasets) & set(tiktok_constants.ANALYTICS_DATASETS)
    ]
    assert not excluded, excluded
    assert len(_analytics_shops()) == len(definitions.constants.SHOPS)


def test_loader_returns_only_asset_definitions() -> None:
    assert len(_ASSET_DEFS) == len(definitions.all_assets)


def test_every_asset_is_covered_by_a_job() -> None:
    uncovered = _ALL_ASSET_KEYS - _COVERED_ASSET_KEYS
    assert not uncovered, (
        "Assets registered without a covering job (they can never be "
        f"scheduled): {sorted(k.to_user_string() for k in uncovered)}"
    )


def test_every_job_carries_domain_and_shop_tags() -> None:
    for job in definitions.jobs:
        assert job.tags.get("domain") == "tiktok_shop", job.name
        assert job.tags.get("tiktok_shop/shop"), (
            f"{job.name} is missing the tiktok_shop/shop tag; the per-shop "
            "run-concurrency limit cannot serialize it"
        )


def test_job_names_follow_the_standard() -> None:
    """Job names are ``tiktok_shop_{region}_{brand}_{dataset}[_cx]_job``.

    No digits anywhere. A dataset named for the API version it reads
    (``shop_performance_202609``) drops that version in its job name, exactly
    as it does in its table name, so the two cannot drift apart as endpoints
    are versioned. The region stays two letters and the whole name stays
    lower snake case. The optional ``_cx`` is pinned separately, by app label.
    """

    pattern = re.compile(r"^tiktok_shop_[a-z]{2}_[a-z_]+_job$")
    for job in definitions.jobs:
        assert pattern.match(job.name), job.name


def test_cx_jobs_are_named_and_tagged_apart_from_d2c() -> None:
    """A CX job is distinguishable from a D2C one at a glance.

    The ``_cx`` suffix and the app tag are what route a failing run to the
    stream that owns it, without anyone decoding the dataset name first.
    Both are derived from ``CX_DATASETS``, so the assertion is really that
    the derivation holds -- which is what names and tags every
    customer-service endpoint in that tuple.
    """

    cx_datasets = set(tiktok_constants.CX_DATASETS)
    seen_cx = 0
    for shop_label, shop_jobs in definitions.SHOP_JOBS.items():
        for dataset, job in shop_jobs.items():
            is_cx = dataset in cx_datasets
            seen_cx += is_cx
            assert job.name.endswith("_cx_job") is is_cx, job.name
            assert job.tags["tiktok_shop/app"] == (
                "cx" if is_cx else "d2c"
            ), f"{job.name} in {shop_label}"

    assert seen_cx == len(definitions.constants.SHOPS) * len(cx_datasets)


def test_schedules_inherit_the_cx_naming_from_their_job() -> None:
    """A schedule is found by the name of the job it runs, so they must agree."""

    for schedule in definitions.schedules:
        stem = schedule.name.removesuffix("_schedule")
        assert any(
            job.name == f"{stem}_job" for job in definitions.jobs
        ), schedule.name


def test_every_job_has_exactly_one_trigger() -> None:
    """A job with no trigger can never run; two would race each other.

    Detail jobs are triggered by a load sensor rather than a schedule, so the
    count is split across both collections.
    """

    schedule_names = {schedule.name for schedule in definitions.schedules}
    sensor_names = {sensor.name for sensor in definitions.detail_sensors}
    assert len(schedule_names) + len(sensor_names) == len(definitions.jobs)
    for job in definitions.jobs:
        stem = job.name.removesuffix("_job")
        triggers = {f"{stem}_schedule"} & schedule_names | {
            f"{stem}_sensor"
        } & sensor_names
        assert len(triggers) == 1, f"{job.name}: {sorted(triggers)}"


def test_every_schedule_respects_environment_default_status() -> None:
    for schedule in definitions.schedules:
        assert (
            schedule.default_status == env_id.default_schedule_status
        ), schedule.name


def test_schedule_crons_use_the_shop_region_slot() -> None:
    """Light datasets take the morning slot, heavy analytics the overnight,
    and the conversation list its own slot, repeated on the busy shops.

    The cron is asked for by shop rather than region, because the
    conversation cadence differs between shops of one region.
    """

    for shop_label, shop_jobs in definitions.SHOP_JOBS.items():
        for dataset, job in shop_jobs.items():
            if dataset in definitions.constants.ANALYTICS_DETAIL_DATASETS:
                continue
            name = f"{job.name.removesuffix('_job')}_schedule"
            schedule = next(s for s in definitions.schedules if s.name == name)
            expected = definitions.constants.schedule_cron(shop_label, dataset)
            assert schedule.cron_schedule == expected, name
            assert schedule.execution_timezone == (
                definitions.constants.schedule_timezone(
                    shop_label, dataset, definitions.EXECUTION_TIMEZONE
                )
            ), name


def test_analytics_list_datasets_run_in_the_overnight_slot() -> None:
    """The hours-long list datasets never share the light morning slot.

    They fetch one API call per video or SKU against a quota shared by every
    shop, so they need an overnight runway and must not pile onto the same
    minute as the light jobs.
    """

    morning = set(definitions.constants.REGION_SCHEDULE_CRONS.values())
    analytics_labels = {
        f"{shop.region}_{shop.brand}" for shop in _analytics_shops()
    }
    for shop_label, shop_jobs in definitions.SHOP_JOBS.items():
        if shop_label not in analytics_labels:
            continue
        for dataset in definitions.constants.ANALYTICS_DATASETS:
            assert dataset in shop_jobs, f"{shop_label}:{dataset}"
        for dataset in definitions.constants.ANALYTICS_LIST_DATASETS:
            cron = definitions.constants.schedule_cron(shop_label, dataset)
            assert cron not in morning, f"{shop_label}:{dataset}"


def test_detail_datasets_have_no_cron_at_all() -> None:
    """Asking for a detail cron is a wiring mistake, so it raises.

    The detail half used to fire ten minutes after its list half on the
    assumption that a per-shop tag-concurrency limit would then queue it
    behind the list run. That limit is not configured on the deployment, and
    ten minutes would not cover a list job anyway: they run for 8.7 to 786
    minutes in production while a detail run reads Snowflake within a minute
    or two of starting. Raising keeps anyone from reinstating the clock.
    """

    for shop in definitions.constants.SHOPS:
        for dataset in definitions.constants.ANALYTICS_DETAIL_DATASETS:
            with pytest.raises(ValueError, match="has no cron"):
                definitions.constants.schedule_cron(
                    f"{shop.region}_{shop.brand}", dataset
                )


def test_no_two_regions_share_an_analytics_slot() -> None:
    """The stagger is the point of the slot, so collisions defeat it.

    TikTok meters these endpoints against a quota shared by every shop, so
    two regions starting together is what exhausts it. Checked across the
    schedules every shop actually generates rather than across the seven
    region values, which cannot collide by construction and so would prove
    nothing.

    Within a region the shops do start together: the stagger bounds what
    runs at once to one region's storefronts, not to one shop.

    The detail jobs are absent because they hold no cron; they inherit this
    stagger through the list run whose load fires them.
    """

    regions_by_cron: dict[str, set[str]] = {}
    for shop in _analytics_shops():
        for dataset in definitions.constants.ANALYTICS_LIST_DATASETS:
            cron = definitions.constants.schedule_cron(
                f"{shop.region}_{shop.brand}", dataset
            )
            regions_by_cron.setdefault(cron, set()).add(shop.region)

    assert regions_by_cron, "no analytics schedules were generated"
    for cron, regions in regions_by_cron.items():
        assert len(regions) == 1, f"{cron} is shared by {sorted(regions)}"


def test_every_shop_resolves_the_provisioned_env_var_names() -> None:
    """Credential names are provisioned per shop; drift breaks prod runs.

    The two original US shops predate the ``{BRAND}_{REGION}`` naming and
    keep their historical prefixes.
    """

    legacy_prefixes = {
        ("ninja_kitchen", "us"): "TIKTOK_SHOP_NINJA_KITCHEN",
        ("shark_home", "us"): "TIKTOK_SHOP_SHARK_HOME",
    }
    for shop in definitions.constants.SHOPS:
        prefix = legacy_prefixes.get(
            (shop.brand, shop.region),
            f"TIKTOK_SHOP_{shop.brand.upper()}_{shop.region.upper()}",
        )
        assert shop.env.app_key == f"{prefix}_API_KEY"
        assert shop.env.app_secret == f"{prefix}_API_SECRET"
        assert shop.env.refresh_token == f"{prefix}_REFRESH_TOKEN"
        assert shop.env.shop_cipher == f"{prefix}_SHOP_CIPHER"
        assert shop.env.shop_id == f"{prefix}_SHOP_ID"


def test_every_shop_resolves_the_provisioned_cx_env_var_names() -> None:
    """The CX app's names are ``{BRAND}_{REGION}_{CREDENTIAL}_CX``, always.

    Unlike the original app, no storefront is exempt: the two US shops that
    keep historical prefixes for their first app still carry the region in
    their CX names, because those apps were provisioned after the standard
    settled. A mismatch here means a prod run authenticating as the wrong
    app, or not at all.
    """

    for shop in definitions.constants.SHOPS:
        prefix = f"TIKTOK_SHOP_{shop.brand.upper()}_{shop.region.upper()}"
        assert shop.env_cx.app_key == f"{prefix}_API_KEY_CX"
        assert shop.env_cx.app_secret == f"{prefix}_API_SECRET_CX"
        assert shop.env_cx.refresh_token == f"{prefix}_REFRESH_TOKEN_CX"
        assert shop.env_cx.shop_cipher == f"{prefix}_SHOP_CIPHER_CX"
        assert shop.env_cx.shop_id == f"{prefix}_SHOP_ID_CX"


def test_the_two_apps_never_share_a_credential_name() -> None:
    """The two credential sets are disjoint for every shop.

    A name appearing in both would mean one app's token being signed with the
    other's secret, which fails only at runtime and only against the API.
    """

    for shop in definitions.constants.SHOPS:
        original = {
            shop.env.app_key,
            shop.env.app_secret,
            shop.env.refresh_token,
            shop.env.shop_cipher,
            shop.env.shop_id,
        }
        cx = {
            shop.env_cx.app_key,
            shop.env_cx.app_secret,
            shop.env_cx.refresh_token,
            shop.env_cx.shop_cipher,
            shop.env_cx.shop_id,
        }
        assert not original & cx, f"{shop.region}_{shop.brand}"


def test_cx_datasets_depend_on_the_cx_access_token() -> None:
    """A CX dataset reads the CX token asset, never the original one.

    The two are separate assets because a token only signs for the app that
    issued it. Wiring a CX download to the original token would authenticate
    as the wrong app, which the API rejects at runtime rather than at
    definition load.

    Derived from ``CX_DATASETS`` rather than naming a dataset, so every
    customer-service endpoint added to that tuple is covered the moment it
    lands.
    """

    suffixes = {
        dataset: _transactional_assets.FILES_ASSET_NAMES[dataset]
        for dataset in tiktok_constants.CX_DATASETS
    }
    cx_files_assets = {
        f"{shop.region}_{shop.brand}_{files_name}": files_name
        for shop in definitions.constants.SHOPS
        for files_name in suffixes.values()
    }
    checked = 0
    for asset in _ASSET_DEFS:
        name = next(iter(asset.keys)).to_user_string()
        files_name = cx_files_assets.get(name)
        if files_name is None:
            continue
        upstream = {
            key.to_user_string()
            for keys in asset.asset_deps.values()
            for key in keys
        }
        prefix = name.removesuffix(f"_{files_name}")
        assert f"{prefix}_access_token_cx" in upstream, name
        assert f"{prefix}_access_token" not in upstream, name
        checked += 1
    assert checked == len(definitions.constants.SHOPS) * len(suffixes)


def test_a_shop_builds_only_the_access_tokens_its_footprint_needs() -> None:
    """An unused token asset would register without a covering job.

    A shop builds a token per app its footprint actually reaches: the CX one
    when it takes anything in ``CX_DATASETS``, the original when it takes
    anything outside. Every storefront takes both today, so both are always
    built -- but the derivation is what this pins, because it is what keeps
    holding as customer-service endpoints join ``CX_DATASETS``.
    """

    token_assets = {
        next(iter(asset.keys)).to_user_string()
        for asset in _ASSET_DEFS
        if "access_token" in next(iter(asset.keys)).to_user_string()
    }
    cx_only = set(tiktok_constants.CX_DATASETS)
    for shop in definitions.constants.SHOPS:
        label = f"{shop.region}_{shop.brand}"
        assert f"{label}_access_token_cx" in token_assets, label
        has_original = bool(set(shop.datasets) - cx_only)
        assert (f"{label}_access_token" in token_assets) is has_original, label


def test_retired_datasets_are_gone() -> None:
    """The 202405 shop performance pipeline no longer registers.

    ``shop_performance`` here is the retired 202405 dataset. The current
    ``shop_performance_202609`` is a separate dataset writing a separate
    table, so the exact-name checks below leave it alone deliberately.
    """

    retired = {"shop_performance"}
    for shop in definitions.constants.SHOPS:
        assert not retired & set(shop.datasets), shop.group_name
        assert not retired & set(shop.tables)
    for shop_jobs in definitions.SHOP_JOBS.values():
        assert not retired & set(shop_jobs)


def test_analytics_shops_ingest_video_and_sku_performance() -> None:
    """The 202509 video and SKU pipelines run for every shop that can.

    They were retired alongside shop performance and later restored, so the
    footprint is asserted rather than assumed. The helper scopes this to the
    shops carrying the analytics datasets, which is currently every one of
    them -- GDPM-11071 established that all 30 storefronts hold the original
    app. ``test_every_shop_runs_the_analytics_footprint`` pins that the
    excluded set is empty, so if a shop ever does lose those datasets this
    assertion narrows visibly instead of quietly covering less.
    """

    restored = {
        "video_performance",
        "video_performance_detail",
        "sku_performance",
        "sku_performance_detail",
    }
    analytics_labels = {
        f"{shop.region}_{shop.brand}" for shop in _analytics_shops()
    }
    for shop in _analytics_shops():
        assert restored <= set(shop.datasets), shop.group_name
    for shop_label, shop_jobs in definitions.SHOP_JOBS.items():
        if shop_label not in analytics_labels:
            continue
        assert restored <= set(shop_jobs), shop_label


def test_every_shop_ingests_conversations_and_messages() -> None:
    """All thirty storefronts, the quiet ones included.

    Some storefronts carry little or no support activity. However few
    conversations they hold, their pipelines must exist; otherwise, when
    traffic arrives, nothing collects it.
    """

    for shop in definitions.constants.SHOPS:
        shop_label = f"{shop.region}_{shop.brand}"
        assert {"conversations", "messages"} <= set(shop.datasets), shop_label
        assert {"conversations", "messages"} <= set(
            definitions.SHOP_JOBS[shop_label]
        ), shop_label


def test_one_job_per_dataset_per_shop() -> None:
    """The download window comes from the table, not from a second job."""

    for shop in definitions.constants.SHOPS:
        shop_label = f"{shop.region}_{shop.brand}"
        assert set(definitions.SHOP_JOBS[shop_label]) == set(shop.datasets)


def test_every_footprint_dataset_has_a_pipeline_builder() -> None:
    """A footprint entry with no builder registers a job selecting nothing.

    Jobs derive from ``Constants.datasets`` while assets derive from the
    builders, so a dataset named in a footprint but reachable by none of them
    would yield a job whose asset selection is empty -- a pipeline that
    silently never runs.

    The builders divide the datasets between them: the merged mapping
    ``main._PIPELINE_BUILDERS`` (the transactional registry plus the CX one,
    which lives in its own module), and the two analytics chains that
    ``main.build_shop`` calls directly (``_video_assets.build_video_assets``
    and ``_analytics_assets.build_sku_assets``), which own the 202509 list and
    detail pairs rather than appearing in any mapping.

    The merged registry is the right thing to check: which of the two modules
    a builder is declared in is a readability decision, not a contract, and
    the union cannot distinguish them.
    """

    buildable = set(main_assets._PIPELINE_BUILDERS) | set(
        tiktok_constants.ANALYTICS_DATASETS
    )
    for shop in definitions.constants.SHOPS:
        missing = set(shop.datasets) - buildable
        assert not missing, (
            f"{shop.region}_{shop.brand} declares datasets with no pipeline "
            f"builder: {sorted(missing)}"
        )


def test_every_dataset_has_a_files_asset_name() -> None:
    """``_build_in_s3_asset`` looks its dataset up in ``FILES_ASSET_NAMES``.

    A dataset missing from that mapping raises ``KeyError`` at definition
    load time, which takes down the whole code location rather than one
    pipeline. Every builder that delegates to the shared S3 asset factory
    goes through that helper, which is both registries rather than the
    transactional one alone -- the CX builders live in their own module but
    use the same lookup. The analytics chains name their own assets and are
    excluded.
    """

    for dataset in main_assets._PIPELINE_BUILDERS:
        assert dataset in _transactional_assets.FILES_ASSET_NAMES, dataset


# --- The list -> detail trigger -------------------------------------------
#
# A detail pipeline chooses what to fetch by reading its list table, so it is
# worthless until that list has been loaded. These pin the mechanism that
# guarantees the order: one asset sensor per detail job, watching that same
# shop's list load asset.


def _detail_sensor(name: str) -> dagster.AssetSensorDefinition:
    """The registered detail sensor called ``name``."""

    return next(s for s in definitions.detail_sensors if s.name == name)


def _tick(  # pylint: disable=protected-access
    sensor: dagster.AssetSensorDefinition,
    instance: dagster.DagsterInstance,
    cursor: "str | None",
) -> "tuple[list[Any], str | None]":
    """The results and cursor from one real tick of ``sensor``.

    Drives the sensor's own wrapped evaluation function, which is what
    performs the event fetch and the positional parameter binding that a
    direct call to the inner closure would bypass. ``evaluate_tick`` would
    additionally resolve the repository, which needs the resources this
    domain's ``Definitions`` only receives from the root merge.
    """

    context = dagster.build_sensor_context(
        instance=instance, sensor_name=sensor.name, cursor=cursor
    )
    results = list(sensor._evaluation_fn(context))
    return results, context._cursor


def test_one_load_sensor_per_detail_job() -> None:
    """Each detail job has exactly one trigger and it is a load sensor."""

    detail_jobs = {
        job.name
        for shop_jobs in definitions.SHOP_JOBS.values()
        for dataset, job in shop_jobs.items()
        if dataset in definitions.constants.ANALYTICS_DETAIL_DATASETS
    }
    assert len(detail_jobs) == len(_analytics_shops()) * len(
        definitions.constants.ANALYTICS_DETAIL_DATASETS
    )
    assert {s.name for s in definitions.detail_sensors} == {
        f"{name.removesuffix('_job')}_sensor" for name in detail_jobs
    }
    assert set(definitions.defs.sensors or []) == set(
        definitions.detail_sensors
    )
    for sensor in definitions.detail_sensors:
        assert sensor.default_status == env_id.default_sensor_status
        assert (
            sensor.minimum_interval_seconds
            == tiktok_constants.LIST_LOAD_SENSOR_INTERVAL_SECONDS
        )


def test_each_sensor_watches_its_own_shop_list_load_asset() -> None:
    """The mapping is per shop, so a cross-shop mix-up must fail here.

    Sampled explicitly as well as checked in bulk: the bulk check rebuilds the
    name from the same parts the production code does and would pass even if
    both sides were wrong, so a handful of literals pin the real answer.
    """

    sampled = {
        "tiktok_shop_us_ninja_kitchen_video_performance_detail_sensor": (
            "us_ninja_kitchen_load_video_performance_to_snowflake",
            "tiktok_shop_us_ninja_kitchen_video_performance_detail_job",
        ),
        "tiktok_shop_uk_shark_home_video_performance_detail_sensor": (
            "uk_shark_home_load_video_performance_to_snowflake",
            "tiktok_shop_uk_shark_home_video_performance_detail_job",
        ),
        "tiktok_shop_mx_ninja_kitchen_sku_performance_detail_sensor": (
            "mx_ninja_kitchen_load_sku_performance_to_snowflake",
            "tiktok_shop_mx_ninja_kitchen_sku_performance_detail_job",
        ),
        "tiktok_shop_us_ninja_kitchen_messages_cx_sensor": (
            "us_ninja_kitchen_load_conversations_to_snowflake",
            "tiktok_shop_us_ninja_kitchen_messages_cx_job",
        ),
        # A storefront with very little support traffic: the wiring must
        # exist however little flows through it.
        "tiktok_shop_pl_shark_clean_messages_cx_sensor": (
            "pl_shark_clean_load_conversations_to_snowflake",
            "tiktok_shop_pl_shark_clean_messages_cx_job",
        ),
    }
    for name, (asset_name, job_name) in sampled.items():
        sensor = _detail_sensor(name)
        assert sensor.asset_key == dagster.AssetKey(asset_name)
        assert [job.name for job in sensor.jobs] == [job_name]

    # Every watched key must be an asset this domain actually registers; a
    # rename in the list pipeline would otherwise silently stop every detail
    # job from ever being triggered again.
    registered = {key for asset in _ASSET_DEFS for key in asset.keys}
    for sensor in definitions.detail_sensors:
        assert sensor.asset_key in registered, sensor.name


def _detail_builds() -> list[tuple[str, str, Any, Any]]:
    """Every detail job with the shop, dataset and sensor it belongs to."""

    builds = []
    for shop_label, shop_jobs in definitions.SHOP_JOBS.items():
        for dataset, job in shop_jobs.items():
            if dataset not in definitions.constants.ANALYTICS_DETAIL_DATASETS:
                continue
            name = f"{job.name.removesuffix('_job')}_sensor"
            builds.append((shop_label, dataset, job, _detail_sensor(name)))
    return builds


def test_no_detail_job_materialises_the_asset_its_sensor_watches() -> None:
    """A detail job must never re-materialise the asset that fires it.

    The hazard is a reasonable-looking change: giving
    ``video_performance_detail_files`` an ``AssetIn`` on the list load, to
    express the dependency it genuinely has. ``AssetSelection.keys(...)
    .upstream()`` then pulls the whole list pipeline into the detail job, the
    detail run re-materialises the watched asset, and the sensor fires itself
    on its own output. There is no cron in this path to break the cycle, so
    every sensor in the fleet would run continuously against a TikTok quota
    shared by every storefront -- and every individual run would look healthy.

    The dependency is real; it is enforced by the sensor, not by the graph.
    """

    builds = _detail_builds()
    assert len(builds) == len(definitions.detail_sensors)
    for _shop_label, _dataset, job, sensor in builds:
        selected = set(job.selection.resolve(_ASSET_DEFS))
        assert selected, job.name
        assert sensor.asset_key not in selected, (
            f"{job.name} materialises "
            f"{sensor.asset_key.to_user_string()}, which {sensor.name} "
            "watches: every run of this job would fire its own sensor, and "
            "no cron is involved that could stop the loop"
        )


def test_a_detail_job_selects_only_its_own_detail_assets() -> None:
    """The detail half of a dataset stands alone but for the access token.

    The check above catches the exact self-trigger; this one catches the
    change that causes it, which is the list pipeline being drawn into the
    detail selection at all. Today that is five assets: the access token,
    ``*_detail_files``, ``*_detail_in_s3``, the detail stage-and-table, and
    the detail load. Anything else means ``.upstream()`` reached further than
    the detail chain.

    The token is the CX one for messages, whose app signs it, and the
    original for video and SKU -- each detail job takes exactly its own.
    """

    for shop_label, dataset, job, _sensor in _detail_builds():
        names = {
            key.to_user_string() for key in job.selection.resolve(_ASSET_DEFS)
        }
        token_suffix = "_cx" if dataset in tiktok_constants.CX_DATASETS else ""
        assert len(names) == 5, f"{job.name}: {sorted(names)}"
        assert f"{shop_label}_access_token{token_suffix}" in names, job.name
        for name in names:
            assert (
                name == f"{shop_label}_access_token{token_suffix}"
                or dataset in name
            ), (
                f"{job.name} selects {name}, which belongs to the list "
                "pipeline; the detail job is triggered by that pipeline's "
                "load and must not re-run it"
            )


# One sensor of each shape: the video one carries no overlap guard, the
# messages one does. The contract below has to hold for both.
_SAMPLED_DETAIL_SENSORS = [
    pytest.param(
        "tiktok_shop_us_ninja_kitchen_video_performance_detail_sensor",
        "video_performance_detail",
        id="video",
    ),
    pytest.param(
        "tiktok_shop_us_ninja_kitchen_messages_cx_sensor",
        "messages",
        id="messages",
    ),
]


@pytest.mark.parametrize(("sensor_name", "dataset"), _SAMPLED_DETAIL_SENSORS)
def test_a_list_load_triggers_that_shops_detail_run(
    sensor_name: str, dataset: str
) -> None:
    """The detail run follows the list load, with no clock involved."""

    sensor = _detail_sensor(sensor_name)
    with dagster.DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=sensor.asset_key)
        )
        # The first tick adopts the position, so drive a second one with the
        # cursor it left behind and load the list again.
        _, cursor = _tick(sensor, instance, None)
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=sensor.asset_key)
        )
        results, _ = _tick(sensor, instance, cursor)

    assert len(results) == 1
    request = results[0]
    assert isinstance(request, dagster.RunRequest)
    # A runless event carries no run id, so the key falls back to the event
    # timestamp -- reaching it at all proves ``asset_event`` really was the
    # event and not the context, which is what a swapped parameter order
    # (Dagster binds the two positionally) would give.
    assert request.run_key is not None
    assert request.run_key.startswith(f"us_ninja_kitchen:{dataset}:manual-")


def test_a_failed_list_run_leaves_the_detail_job_alone() -> None:
    """A failed list load must not hand the detail job a stale table.

    A run that fails never materialises the load asset -- it is the final step
    of the list pipeline -- so the sensor sees no new event and skips. With no
    fallback cron there is no path on which the detail job reads a list that
    was never refreshed; the next successful load, retry or not, fires it.
    """

    sensor = _detail_sensor(
        "tiktok_shop_us_ninja_kitchen_video_performance_detail_sensor"
    )
    other = _detail_sensor(
        "tiktok_shop_uk_shark_home_video_performance_detail_sensor"
    )
    with dagster.DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=sensor.asset_key)
        )
        _, cursor = _tick(sensor, instance, cursor=None)
        # Tonight's list run fails: no new materialisation is recorded.
        results, _ = _tick(sensor, instance, cursor)
        # Nor does another shop's successful load stand in for this one.
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=other.asset_key)
        )
        cross_shop, _ = _tick(sensor, instance, cursor)

    assert [type(result) for result in results] == [dagster.SkipReason]
    assert [type(result) for result in cross_shop] == [dagster.SkipReason]


@pytest.mark.parametrize(("sensor_name", "_dataset"), _SAMPLED_DETAIL_SENSORS)
def test_the_first_tick_adopts_the_position_without_running_detail(
    sensor_name: str, _dataset: str
) -> None:
    """Rollout must not put every storefront on the quota at once.

    An empty cursor makes Dagster answer with the newest materialisation ever
    recorded, which at rollout is a list load that is already hours old.
    Firing on it would start every detail job in the fleet within one tick of
    the code location loading. Adopting the position costs one list load's
    trigger: a night for video, SKU and most messages sensors, three hours
    for a high-volume shop's messages. Nothing is lost either way. A video or
    SKU item requalifies once its detail row is older than its latest
    activity plus ``DETAIL_ACTIVE_ITEM_DAYS``, and one never fetched always
    qualifies; the message gate selects every conversation whose newest
    message is still unstored.
    """

    sensor = _detail_sensor(sensor_name)
    with dagster.DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(
            dagster.AssetMaterialization(asset_key=sensor.asset_key)
        )
        results, cursor = _tick(sensor, instance, cursor=None)

    assert [type(result) for result in results] == [dagster.SkipReason]
    # The cursor still advances, so the adopted event is never replayed.
    assert cursor


def test_the_run_key_tells_one_list_load_from_the_next() -> None:
    """One detail run per list LOAD, not per clock period.

    A date-granular key would collapse a retry or a manual re-run of the list
    job into the first key of the day and defer those rows to tomorrow, which
    is the lag this trigger exists to remove.
    """

    first = definitions.detail_run_request(
        "us_ninja_kitchen", "video_performance_detail", "run-a", 1.0
    )
    second = definitions.detail_run_request(
        "us_ninja_kitchen", "video_performance_detail", "run-b", 1.0
    )
    assert first.run_key != second.run_key
    assert first.run_key == "us_ninja_kitchen:video_performance_detail:run-a"

    # A runless materialisation reported by hand carries an empty run id, so
    # the key falls back to the event timestamp instead of colliding.
    manual_first = definitions.detail_run_request(
        "us_ninja_kitchen", "video_performance_detail", "", 1.0
    )
    manual_second = definitions.detail_run_request(
        "us_ninja_kitchen", "video_performance_detail", "", 2.0
    )
    assert manual_first.run_key != manual_second.run_key

    # The shop and dataset are part of the key, so two shops loading in the
    # same second cannot dedupe each other away.
    assert (
        first.run_key
        != definitions.detail_run_request(
            "uk_shark_home", "video_performance_detail", "run-a", 1.0
        ).run_key
    )
    assert (
        first.run_key
        != definitions.detail_run_request(
            "us_ninja_kitchen", "sku_performance_detail", "run-a", 1.0
        ).run_key
    )


# --- The messages overlap guard --------------------------------------------
#
# The conversation list loads up to eight times a day, so a messages run can
# still be going when the next load fires its sensor. Nothing on the
# deployment serialises two runs of one job, so the messages sensor skips a
# tick while one is in progress. The video and SKU sensors deliberately do
# not, and these pin both halves.


def _armed(
    sensor: dagster.AssetSensorDefinition, instance: dagster.DagsterInstance
) -> "str | None":
    """The cursor of a sensor past its first tick, with nothing pending."""

    instance.report_runless_asset_event(
        dagster.AssetMaterialization(asset_key=sensor.asset_key)
    )
    _, cursor = _tick(sensor, instance, None)
    return cursor


def _in_progress(
    instance: dagster.DagsterInstance, sensor: dagster.AssetSensorDefinition
) -> dagster.DagsterRun:
    """A run of the sensor's own job that has started and not finished."""

    return instance.add_run(
        dagster.DagsterRun(
            job_name=sensor.jobs[0].name,
            run_id=f"busy-{sensor.name}",
            status=dagster.DagsterRunStatus.STARTED,
        )
    )


def _load(
    instance: dagster.DagsterInstance, sensor: dagster.AssetSensorDefinition
) -> None:
    instance.report_runless_asset_event(
        dagster.AssetMaterialization(asset_key=sensor.asset_key)
    )


def test_a_messages_tick_is_skipped_while_its_job_is_running() -> None:
    """Two messages runs on one shop share one set of credentials and quota.

    Once the running one finishes, the next list load fires normally.
    """

    sensor = _detail_sensor("tiktok_shop_us_ninja_kitchen_messages_cx_sensor")
    with dagster.DagsterInstance.ephemeral() as instance:
        cursor = _armed(sensor, instance)
        run = _in_progress(instance, sensor)
        _load(instance, sensor)
        skipped, cursor = _tick(sensor, instance, cursor)

        instance.report_run_failed(run)
        _load(instance, sensor)
        fired, _ = _tick(sensor, instance, cursor)

    assert [type(result) for result in skipped] == [dagster.SkipReason]
    assert sensor.jobs[0].name in str(skipped[0].skip_message)
    assert [type(result) for result in fired] == [dagster.RunRequest]


def test_a_skipped_messages_tick_is_not_replayed() -> None:
    """Dagster advances the cursor even when the sensor skips.

    The skipped load is therefore never replayed, and that is what makes the
    guard cheap: the messages gate re-reads everything outstanding on the
    next run, so a dropped trigger costs latency and never data. If this ever
    starts replaying, a long run would be followed by an immediate second one
    and the reasoning behind the guard needs revisiting.
    """

    sensor = _detail_sensor("tiktok_shop_us_ninja_kitchen_messages_cx_sensor")
    with dagster.DagsterInstance.ephemeral() as instance:
        cursor = _armed(sensor, instance)
        run = _in_progress(instance, sensor)
        _load(instance, sensor)
        _, after_skip = _tick(sensor, instance, cursor)

        instance.report_run_failed(run)
        replayed, _ = _tick(sensor, instance, after_skip)

    assert after_skip and after_skip != cursor
    assert [type(result) for result in replayed] == [dagster.SkipReason]


@pytest.mark.parametrize(
    "sensor_name",
    [
        "tiktok_shop_us_ninja_kitchen_video_performance_detail_sensor",
        "tiktok_shop_us_ninja_kitchen_sku_performance_detail_sensor",
    ],
)
def test_the_overlap_guard_leaves_video_and_sku_alone(
    sensor_name: str,
) -> None:
    """The video and SKU sensors fire on every list load, running or not.

    Only the messages sensor skips while its job is running. The video and
    SKU lists load once a night, and a detail run that a list retry would
    have fired must still be fired; the guard spreading to them would
    silently drop those runs.
    """

    sensor = _detail_sensor(sensor_name)
    with dagster.DagsterInstance.ephemeral() as instance:
        cursor = _armed(sensor, instance)
        _in_progress(instance, sensor)
        _load(instance, sensor)
        results, _ = _tick(sensor, instance, cursor)

    assert [type(result) for result in results] == [dagster.RunRequest]
