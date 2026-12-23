"""Per-dataset pipeline assets for a TikTok Shop storefront.

Each ``build_*_pipeline`` factory creates the four assets of one dataset's
pipeline — local download files, S3 upload, Snowflake stage-and-table, and
the Snowflake load — returned as a :class:`Pipeline`. ``build_access_token``
creates the shared token asset the download assets depend on. The composer
``main.build_shop`` selects the pipelines matching a shop's ``datasets``
footprint.

Products rebuild their table atomically from a full snapshot. Orders, returns,
and the performance datasets in :mod:`._performance_download` download a window
instead -- the first two resume from what their own table holds, the rest are
bounded by how far their API reaches -- so all of them merge rather than
rebuild. Shop performance in :mod:`._shop_performance_download` merges for the
same reason: its endpoint reaches back 364 days, so a rebuild would discard
every older row once the table outlives that window.
"""

from __future__ import annotations

import datetime
import math
import pathlib
from typing import Final, NamedTuple, cast

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from dagster import (
    AssetCheckResult,
    AssetCheckSpec,
    AssetIn,
    AssetsDefinition,
    EnvVar,
    Field,
    MaterializeResult,
    asset,
)
from sharkninja.common import constants as common_constants

from .. import _snowflake
from .. import constants as tiktok_constants
from . import (
    _performance_download,
    _shop_performance_download,
    _snowflake_ops,
    _transactional_download,
    utils,
)


def _update_time_config_schema(noun: str) -> dict[str, Field]:
    """The per-run override on a transactional dataset's files asset.

    Orders and returns both size their window from the newest ``update_time``
    already stored, so a positive value here is only for a deliberate one-off
    pull. One factory keeps the two descriptions from drifting apart.
    """

    return {
        "lookback_days": Field(
            int,
            default_value=0,
            description=(
                f"Number of days of {noun} history to fetch. 0 (default) "
                f"derives the window from the newest {noun} update already "
                "in the table, never narrower than "
                f"{tiktok_constants.TRANSACTIONAL_OVERLAP_DAYS} days and "
                f"wider after a missed run. A table holding no {noun}s "
                "fetches the full history."
            ),
        ),
    }


_ORDERS_CONFIG_SCHEMA = _update_time_config_schema("order")
_RETURNS_CONFIG_SCHEMA = _update_time_config_schema("return")


# Per-run override on the performance ``*_files`` assets. The window
# normally sizes itself from the newest day already stored, so a positive
# value here is only for a deliberate one-off pull.
_PERFORMANCE_CONFIG_SCHEMA = {
    "lookback_days": Field(
        int,
        default_value=0,
        description=(
            "Number of days of performance history to fetch, ending with "
            "yesterday. 0 (default) derives the window from the newest day "
            "already in the table. Capped either way at the API's rolling "
            f"floor of {tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS} days."
        ),
    ),
}


class Pipeline(NamedTuple):
    """The four assets of one dataset's ingestion pipeline."""

    files: AssetsDefinition
    in_s3: AssetsDefinition
    stage_and_table: AssetsDefinition
    load: AssetsDefinition


class _StageAndTableSpec(NamedTuple):
    """Naming and wiring of one dataset's stage-and-table asset."""

    asset_name: str
    in_s3_name: str
    column_name: str
    description: str


class _CheckedLoadSpec(NamedTuple):
    """Naming and keys of one dataset's checked load asset."""

    load_name: str
    check_name: str
    check_noun: str
    column_name: str
    unique_key: str
    description: str
    # Overrides the check description derived from ``check_noun``, for a key
    # the derived wording does not fit -- a date is not an "id".
    check_description: str | None = None
    # Whether the staged files are merged into the table on ``unique_key``
    # rather than replacing it. Set for a dataset whose download is a window,
    # since an overwrite would leave the table holding only that window.
    merges: bool = False


class CheckedMergeSpec(NamedTuple):
    """What differs between the CX datasets' otherwise identical tails."""

    dataset: str
    unique_key: str
    description: str
    check_description: str
    # The duplicate check's name. ``None`` keeps the
    # ``no_duplicate_{dataset}_days`` the date-keyed datasets registered
    # with; a check's name is its identity in Dagster, so renaming theirs
    # would orphan the history recorded against it.
    check_name: str | None = None


class _UpdateTimeWindowSpec(NamedTuple):
    """What one ``update_time``-windowed dataset resumes from.

    Orders and returns differ only in which table and VARIANT column hold
    their watermark. ``overlap_days`` is a field rather than a direct read of
    the constant so one dataset could widen its margin without the other.
    """

    dataset: str
    column_name: str
    overlap_days: int = tiktok_constants.TRANSACTIONAL_OVERLAP_DAYS


_ORDERS_WINDOW: Final = _UpdateTimeWindowSpec(
    dataset="orders", column_name="order_data"
)
_RETURNS_WINDOW: Final = _UpdateTimeWindowSpec(
    dataset="returns", column_name="return_data"
)


class _MergePipelineSpec(NamedTuple):
    """Naming and merge keys of one window-merged dataset's pipeline."""

    dataset: str
    column_name: str
    date_key: str
    unique_key: str
    description: str


def build_access_token(
    asset_prefix: str,
    cfg: tiktok_constants.Constants,
    *,
    env: tiktok_constants.EnvVars | None = None,
    suffix: str = "",
) -> AssetsDefinition:
    """An access-token asset the shop's download assets depend on.

    A shop registers one of these per app it uses: the default covers the
    original app, and ``suffix="_cx"`` with ``env=cfg.env_cx`` covers the
    second app that serves :data:`constants.CX_DATASETS`. They are separate
    assets because a token is only valid for the app that issued it.
    """

    env = env or cfg.env

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}access_token{suffix}",
    )
    def access_token(context) -> str:  # type: ignore[override]
        """Refresh the TikTok Shop access token."""

        return utils.refresh_access_token(context, env)

    return access_token


def build_orders_pipeline(
    asset_prefix: str, cfg: tiktok_constants.Constants
) -> Pipeline:
    """The orders ingestion pipeline for one shop."""

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}order_files",
        ins={"access_token": AssetIn(key=f"{asset_prefix}access_token")},
        config_schema=_ORDERS_CONFIG_SCHEMA,
    )
    def order_files(  # type: ignore[override]
        context, access_token: str, snowflake: SnowflakeResource
    ) -> pathlib.Path:
        """Download orders and store them locally.

        The window is derived from the newest order update the shop's table
        already holds, so a routine run walks days rather than the whole
        history; a positive ``lookback_days`` op config is only for a one-off.
        """

        auth = credentials(cfg, access_token)
        shop_id = cast(str, EnvVar(cfg.env.shop_id).get_value())
        return _transactional_download.download_orders(
            context,
            auth,
            shop_id,
            local_dir=cfg.tables["orders"].local_dir,
            lookback_days=_resolve_update_time_lookback(
                context, cfg, snowflake, _ORDERS_WINDOW
            ),
        )

    in_s3 = _build_in_s3_asset(
        asset_prefix, cfg, dataset="orders", table_config=cfg.tables["orders"]
    )
    stage_and_table = _build_stage_and_table_asset(
        asset_prefix,
        cfg.tables["orders"],
        _StageAndTableSpec(
            asset_name="snowflake_stage_and_table",
            in_s3_name="orders_in_s3",
            column_name="order_data",
            description="Create the Snowflake stage and table.",
        ),
    )
    load = _build_checked_load_asset(
        asset_prefix,
        cfg.tables["orders"],
        stage_and_table,
        _CheckedLoadSpec(
            load_name="load_orders_to_snowflake",
            check_name="no_duplicate_orders",
            check_noun="order",
            column_name="order_data",
            unique_key="id",
            description=(
                "Orders from the staged S3 export merged into the Snowflake "
                "table on the order id."
            ),
            merges=True,
        ),
    )
    return Pipeline(order_files, in_s3, stage_and_table, load)


def build_products_pipeline(
    asset_prefix: str, cfg: tiktok_constants.Constants
) -> Pipeline:
    """The products ingestion pipeline for one shop."""

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}product_files",
        ins={"access_token": AssetIn(key=f"{asset_prefix}access_token")},
    )
    def product_files(context, access_token: str) -> pathlib.Path:  # type: ignore[override]
        """Download products and store them locally."""

        auth = credentials(cfg, access_token)
        return _transactional_download.download_products(
            context,
            auth,
            local_dir=cfg.tables["products"].local_dir,
        )

    in_s3 = _build_in_s3_asset(
        asset_prefix,
        cfg,
        dataset="products",
        table_config=cfg.tables["products"],
    )
    stage_and_table = _build_stage_and_table_asset(
        asset_prefix,
        cfg.tables["products"],
        _StageAndTableSpec(
            asset_name="snowflake_product_stage_and_table",
            in_s3_name="products_in_s3",
            column_name="product_data",
            description="Create the Snowflake stage and table for products.",
        ),
    )
    load = _build_checked_load_asset(
        asset_prefix,
        cfg.tables["products"],
        stage_and_table,
        _CheckedLoadSpec(
            load_name="load_products_to_snowflake",
            check_name="no_duplicate_products",
            check_noun="product",
            column_name="product_data",
            unique_key="id",
            description=(
                "Products loaded into the Snowflake table from the staged "
                "S3 export."
            ),
        ),
    )
    return Pipeline(product_files, in_s3, stage_and_table, load)


def build_returns_pipeline(
    asset_prefix: str, cfg: tiktok_constants.Constants
) -> Pipeline:
    """The returns ingestion pipeline for one shop."""

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}return_files",
        ins={"access_token": AssetIn(key=f"{asset_prefix}access_token")},
        config_schema=_RETURNS_CONFIG_SCHEMA,
    )
    def return_files(  # type: ignore[override]
        context, access_token: str, snowflake: SnowflakeResource
    ) -> pathlib.Path:
        """Download returns and store them locally.

        The window is derived from the newest return update the shop's table
        already holds, exactly as orders does; a positive ``lookback_days`` op
        config is only for a deliberate one-off pull.
        """

        auth = credentials(cfg, access_token)
        shop_id = cast(str, EnvVar(cfg.env.shop_id).get_value())
        return _transactional_download.download_returns(
            context,
            auth,
            shop_id,
            local_dir=cfg.tables["returns"].local_dir,
            lookback_days=_resolve_update_time_lookback(
                context, cfg, snowflake, _RETURNS_WINDOW
            ),
        )

    in_s3 = _build_in_s3_asset(
        asset_prefix,
        cfg,
        dataset="returns",
        table_config=cfg.tables["returns"],
    )
    stage_and_table = _build_stage_and_table_asset(
        asset_prefix,
        cfg.tables["returns"],
        _StageAndTableSpec(
            asset_name="snowflake_return_stage_and_table",
            in_s3_name="returns_in_s3",
            column_name="return_data",
            description="Create the Snowflake stage and table for returns.",
        ),
    )
    load = _build_checked_load_asset(
        asset_prefix,
        cfg.tables["returns"],
        stage_and_table,
        _CheckedLoadSpec(
            load_name="load_returns_to_snowflake",
            check_name="no_duplicate_returns",
            check_noun="return",
            column_name="return_data",
            unique_key="return_id",
            description=(
                "Returns from the staged S3 export merged into the Snowflake "
                "table on the return id."
            ),
            merges=True,
        ),
    )
    return Pipeline(return_files, in_s3, stage_and_table, load)


def build_product_performance_funnel_pipeline(
    asset_prefix: str, cfg: tiktok_constants.Constants
) -> Pipeline:
    """The product performance funnel pipeline for one shop."""

    spec = _MergePipelineSpec(
        dataset="product_performance_funnel",
        column_name="product_performance_funnel_data",
        date_key="date",
        unique_key="id",
        description=(
            "Per-product daily performance metrics from the TikTok "
            "analytics API, merged into the Snowflake table on product "
            "and day."
        ),
    )

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}product_performance_funnel_files",
        ins={"access_token": AssetIn(key=f"{asset_prefix}access_token")},
        config_schema=_PERFORMANCE_CONFIG_SCHEMA,
    )
    def product_performance_funnel_files(  # type: ignore[override]
        context, access_token: str, snowflake: SnowflakeResource
    ) -> pathlib.Path:
        """Per-product traffic and conversion metrics, one file set per day.

        The API reports a window's totals with no per-record date, so each
        day is fetched separately and stamped, giving a daily series.
        """

        return _performance_download.download_product_performance_funnel(
            context,
            credentials(cfg, access_token),
            local_dir=cfg.tables[spec.dataset].local_dir,
            lookback_days=_resolve_lookback(context, cfg, spec, snowflake),
        )

    return _build_merge_pipeline(
        asset_prefix, cfg, product_performance_funnel_files, spec
    )


def build_video_performance_funnel_pipeline(
    asset_prefix: str, cfg: tiktok_constants.Constants
) -> Pipeline:
    """The video performance funnel pipeline for one shop."""

    spec = _MergePipelineSpec(
        dataset="video_performance_funnel",
        column_name="video_performance_funnel_data",
        date_key="date",
        unique_key="id",
        description=(
            "Per-video daily performance metrics from the TikTok analytics "
            "API, merged into the Snowflake table on video and day."
        ),
    )

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}video_performance_funnel_files",
        ins={"access_token": AssetIn(key=f"{asset_prefix}access_token")},
        config_schema=_PERFORMANCE_CONFIG_SCHEMA,
    )
    def video_performance_funnel_files(  # type: ignore[override]
        context, access_token: str, snowflake: SnowflakeResource
    ) -> pathlib.Path:
        """Per-video traffic and conversion metrics, one file set per day.

        The API reports a window's totals with no per-record date, so each
        day is fetched separately and stamped, giving a daily series.
        """

        return _performance_download.download_video_performance_funnel(
            context,
            credentials(cfg, access_token),
            local_dir=cfg.tables[spec.dataset].local_dir,
            lookback_days=_resolve_lookback(context, cfg, spec, snowflake),
        )

    return _build_merge_pipeline(
        asset_prefix, cfg, video_performance_funnel_files, spec
    )


def build_shop_performance_202609_pipeline(
    asset_prefix: str, cfg: tiktok_constants.Constants
) -> Pipeline:
    """The shop performance ingestion pipeline for one shop.

    Like the performance-list datasets, the load **merges**. One request
    reaches every day the endpoint holds, but the table outlives that
    window, so an ``INSERT OVERWRITE`` would delete every row older than
    ``SHOP_PERFORMANCE_HISTORY_DAYS`` on each run.
    """

    dataset = "shop_performance_202609"
    table_config = cfg.tables[dataset]

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}{FILES_ASSET_NAMES[dataset]}",
        ins={"access_token": AssetIn(key=f"{asset_prefix}access_token_cx")},
    )
    # ``context`` is left unannotated as every asset body in this module
    # is: ``from __future__ import annotations`` makes the annotation a
    # string, which Dagster cannot resolve, and it rejects the asset at
    # import time. Plain helpers are annotated normally.
    def shop_performance_files(  # type: ignore[override]
        context, access_token: str
    ) -> pathlib.Path:
        """One local JSON array of the endpoint's whole history window.

        A single ranged request covers the window, so this is one file of
        daily records rather than one file per day.
        """

        auth = credentials(cfg, access_token, env=cfg.env_cx)
        return _shop_performance_download.download_shop_performance(
            context,
            auth,
            local_dir=table_config.local_dir,
            lookback_days=(tiktok_constants.SHOP_PERFORMANCE_HISTORY_DAYS),
        )

    return build_checked_merge_pipeline(
        asset_prefix,
        cfg,
        shop_performance_files,
        CheckedMergeSpec(
            dataset=dataset,
            unique_key="date",
            description=(
                "Shop performance merged into the Snowflake table from the "
                "staged S3 export, one row per shop-day."
            ),
            check_description=(
                "Verifies no date holds more than one row after the merge. "
                "The download rejects a repeated date at source, so this is "
                "a backstop rather than the guarantee."
            ),
        ),
    )


def build_checked_merge_pipeline(
    asset_prefix: str,
    cfg: tiktok_constants.Constants,
    files: AssetsDefinition,
    spec: "CheckedMergeSpec",
) -> Pipeline:
    """The S3, stage-and-table and merge-load tail shared by the CX datasets.

    Every CX dataset merges its download into the table on a single key, so
    everything downstream of the download is the same shape. Only the key,
    the check's name and the wording differ, which is what ``spec`` carries.
    """

    table_config = cfg.tables[spec.dataset]
    column_name = tiktok_constants.payload_column(spec.dataset)
    in_s3 = _build_in_s3_asset(
        asset_prefix, cfg, dataset=spec.dataset, table_config=table_config
    )
    stage_and_table = _build_stage_and_table_asset(
        asset_prefix,
        table_config,
        _StageAndTableSpec(
            asset_name=f"{spec.dataset}_snowflake_stage_and_table",
            in_s3_name=f"{spec.dataset}_in_s3",
            column_name=column_name,
            description=(
                f"The Snowflake stage and table that hold {spec.dataset}."
            ),
        ),
    )
    load_to_snowflake = _build_checked_load_asset(
        asset_prefix,
        table_config,
        stage_and_table,
        _CheckedLoadSpec(
            load_name=f"load_{spec.dataset}_to_snowflake",
            check_name=(
                spec.check_name or f"no_duplicate_{spec.dataset}_days"
            ),
            check_noun="shop-day",
            column_name=column_name,
            unique_key=spec.unique_key,
            description=spec.description,
            check_description=spec.check_description,
            merges=True,
        ),
    )
    return Pipeline(files, in_s3, stage_and_table, load_to_snowflake)


# Builder per dataset, keyed by the footprint names used in
# ``Constants.datasets``.
PIPELINE_BUILDERS: Final = {
    "orders": build_orders_pipeline,
    "products": build_products_pipeline,
    "returns": build_returns_pipeline,
    "product_performance_funnel": build_product_performance_funnel_pipeline,
    "video_performance_funnel": build_video_performance_funnel_pipeline,
    "shop_performance_202609": build_shop_performance_202609_pipeline,
}


def credentials(
    cfg: tiktok_constants.Constants,
    access_token: str,
    *,
    env: tiktok_constants.EnvVars | None = None,
) -> utils.ApiCredentials:
    """API credentials resolved from the shop's environment variables.

    ``env`` selects which of the shop's two apps to sign as, defaulting to
    the original one. A token only signs for the app that issued it, so the
    token and the credential set must come from the same app.
    """

    env = env or cfg.env
    return utils.ApiCredentials(
        access_token=access_token,
        app_key=cast(str, EnvVar(env.app_key).get_value()),
        app_secret=cast(str, EnvVar(env.app_secret).get_value()),
        shop_cipher=cast(str, EnvVar(env.shop_cipher).get_value()),
    )


def _resolve_update_time_lookback(
    context: dagster.AssetExecutionContext,
    cfg: tiktok_constants.Constants,
    snowflake: SnowflakeResource,
    spec: "_UpdateTimeWindowSpec",
) -> int:
    """The days of history an ``update_time``-windowed run should download.

    Serves both orders and returns. A positive ``lookback_days`` op config
    wins outright, for a deliberate one-off pull. Otherwise the window starts
    ``spec.overlap_days`` before the newest ``update_time`` the shop's own
    table already holds, so a run after a missed schedule widens itself and
    leaves no gap. An absent or empty table reports no watermark and the run
    takes the full history.

    The walk does not depend on the API returning results in ascending
    ``update_time`` order; see
    ``_transactional_download._update_time_window_body``.
    """

    override = context.op_config["lookback_days"]
    if override > 0:
        return override

    table_config = cfg.tables[spec.dataset]
    with snowflake.get_connection() as conn:
        watermark = _snowflake_ops.SnowflakeOps(
            context, conn
        ).latest_epoch_second(
            table_config.table,
            column_name=spec.column_name,
            time_key="update_time",
        )
    if watermark is None:
        context.log.info(
            "No stored %s; downloading the full history", spec.dataset
        )
        return 0

    newest = datetime.datetime.fromtimestamp(
        watermark, tz=datetime.timezone.utc
    )
    # The window starts ``overlap_days`` before the watermark, not at it, so
    # the reach back from today is the gap plus the overlap. Taking the larger
    # of the two instead would drop the overlap for any shop whose newest
    # update is older than it -- a quiet shop, or any shop after a missed run
    # -- leaving exactly the records the overlap exists to revisit unvisited.
    gap = datetime.datetime.now(datetime.timezone.utc) - newest
    lookback = math.ceil(
        (gap + datetime.timedelta(days=spec.overlap_days))
        / datetime.timedelta(days=1)
    )
    context.log.info(
        "Newest stored %s update is %s; downloading %s days",
        spec.dataset,
        newest.isoformat(),
        lookback,
    )
    return lookback


def _resolve_lookback(
    context,
    cfg: tiktok_constants.Constants,
    spec: "_MergePipelineSpec",
    snowflake: SnowflakeResource,
) -> int:
    """The number of days this run should download, ending with yesterday.

    A positive ``lookback_days`` op config wins outright, for a deliberate
    one-off pull. Otherwise the window spans from the newest day already
    stored to yesterday, so a run after an outage widens itself and no gap
    is left behind. It never shrinks below
    :data:`~sharkninja.tiktok_shop.constants.PERFORMANCE_LOOKBACK_DAYS`,
    because the API restates recent days as attribution settles, and never
    exceeds the API's rolling history floor. An empty or absent table means
    a first load, which takes the widest window the API serves.
    """

    override = context.op_config["lookback_days"]
    maximum = tiktok_constants.PERFORMANCE_MAX_HISTORY_DAYS
    if override > 0:
        return min(override, maximum)

    with snowflake.get_connection() as conn:
        latest = _snowflake_ops.SnowflakeOps(context, conn).latest_dated_row(
            cfg.tables[spec.dataset].table,
            column_name=spec.column_name,
            date_key=spec.date_key,
        )
    if latest is None:
        context.log.info("No stored history; downloading %s days", maximum)
        return maximum

    today = datetime.datetime.now(datetime.timezone.utc).date()
    gap = (today - latest).days
    lookback = min(
        maximum, max(tiktok_constants.PERFORMANCE_LOOKBACK_DAYS, gap)
    )
    context.log.info(
        "Newest stored day is %s; downloading %s days",
        latest.isoformat(),
        lookback,
    )
    return lookback


def _build_merge_pipeline(
    asset_prefix: str,
    cfg: tiktok_constants.Constants,
    files: AssetsDefinition,
    spec: _MergePipelineSpec,
) -> Pipeline:
    """The S3, stage-and-table, and merge-load assets for a dated dataset.

    The download only reaches back a rolling window, so the load merges that
    window into the table rather than rebuilding it; older rows are retained
    because Snowflake is the system of record beyond the API's floor.
    """

    table_config = cfg.tables[spec.dataset]
    in_s3 = _build_in_s3_asset(
        asset_prefix, cfg, dataset=spec.dataset, table_config=table_config
    )
    stage_and_table = _build_stage_and_table_asset(
        asset_prefix,
        table_config,
        _StageAndTableSpec(
            asset_name=f"{spec.dataset}_snowflake_stage_and_table",
            in_s3_name=f"{spec.dataset}_in_s3",
            column_name=spec.column_name,
            description=(
                f"Create the Snowflake stage and table for {spec.dataset}."
            ),
        ),
    )

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}load_{spec.dataset}_to_snowflake",
        compute_kind=common_constants.SNOWFLAKE,
        deps=[stage_and_table],
        description=spec.description,
    )
    def load_to_snowflake(  # type: ignore[override]
        context,
        snowflake: SnowflakeResource,
    ) -> MaterializeResult:
        """The dataset's table with the staged window merged into it."""

        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.merge_dated_into_table(
                table_config.table,
                table_config.stage,
                column_name=spec.column_name,
                keys=_snowflake.DatedMergeKeys(
                    unique_key=spec.unique_key,
                    date_key=spec.date_key,
                ),
            )
            row_count = sf.row_count(table_config.table)
        # The merge preserves rows older than the API's floor, so this is the
        # table's total rather than the count this run contributed.
        context.log.info(
            "Merged the staged window into %s, which now holds %s rows",
            table_config.table,
            row_count,
        )
        return MaterializeResult(metadata={"row_count": row_count})

    return Pipeline(files, in_s3, stage_and_table, load_to_snowflake)


def _build_in_s3_asset(
    asset_prefix: str,
    cfg: tiktok_constants.Constants,
    *,
    dataset: str,
    table_config: tiktok_constants.TableConfig,
) -> AssetsDefinition:
    """The S3-upload asset for one dataset's downloaded files."""

    files_name = FILES_ASSET_NAMES[dataset]
    noun = files_name.removesuffix("_files").replace("_", " ")

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}{dataset}_in_s3",
        compute_kind=common_constants.S3,
        ins={"files": AssetIn(key=f"{asset_prefix}{files_name}")},
        description=f"Upload downloaded {noun} files to S3.",
    )
    def dataset_in_s3(  # type: ignore[override]
        context,
        files: pathlib.Path,
        tiktok_s3_resource: s3.S3Resource,
    ) -> str:
        """Upload downloaded files to S3."""

        return utils.upload_directory_to_s3(
            context,
            tiktok_s3_resource,
            files,
            cfg.env,
            table_config.s3_prefix,
        )

    return dataset_in_s3


# Files-asset name per dataset; the plural dataset key differs from the
# singular files-asset stem (``orders`` -> ``order_files``).
FILES_ASSET_NAMES = {
    "orders": "order_files",
    "products": "product_files",
    "returns": "return_files",
    "product_performance_funnel": "product_performance_funnel_files",
    "video_performance_funnel": "video_performance_funnel_files",
    "shop_performance_202609": "shop_performance_202609_files",
    "customer_service_performance_202407": (
        "customer_service_performance_202407_files"
    ),
    "conversations": "conversations_files",
    "messages": "messages_files",
}


def _build_stage_and_table_asset(
    asset_prefix: str,
    table_config: tiktok_constants.TableConfig,
    spec: _StageAndTableSpec,
) -> AssetsDefinition:
    """The stage-and-table asset for one dataset."""

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}{spec.asset_name}",
        compute_kind=common_constants.SNOWFLAKE,
        ins={"in_s3": AssetIn(key=f"{asset_prefix}{spec.in_s3_name}")},
        description=spec.description,
    )
    def stage_and_table(  # type: ignore[override]
        context,
        in_s3: str,
        snowflake: SnowflakeResource,
        tiktok_s3_resource: s3.S3Resource,
    ) -> tuple[str, str]:
        """Create the dataset's Snowflake stage and table."""

        stage_name = table_config.stage
        table_name = table_config.table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            sf.create_table(table_name, spec.column_name)
            sf.create_stage(tiktok_s3_resource, stage_name, in_s3)
        return stage_name, table_name

    return stage_and_table


def _build_checked_load_asset(
    asset_prefix: str,
    table_config: tiktok_constants.TableConfig,
    stage_and_table: AssetsDefinition,
    spec: _CheckedLoadSpec,
) -> AssetsDefinition:
    """The load asset with its duplicate-key check for one dataset.

    The staged files either rebuild the table atomically or, when
    ``spec.merges`` is set, are merged into it on the unique key. Both paths
    dedupe on that key, so the check reads the same either way.
    """

    load_noun = "merge" if spec.merges else "atomic full reload"
    check_specs = [
        AssetCheckSpec(
            name=spec.check_name,
            asset=f"{asset_prefix}{spec.load_name}",
            description=spec.check_description
            or (
                f"Verifies no duplicate {spec.check_noun} ids remain after "
                f"the {load_noun}."
            ),
        )
    ]

    @asset(
        group_name=tiktok_constants.GROUP_NAME,
        name=f"{asset_prefix}{spec.load_name}",
        compute_kind=common_constants.SNOWFLAKE,
        deps=[stage_and_table],
        check_specs=check_specs,
        description=spec.description,
    )
    def load_to_snowflake(  # type: ignore[override]
        context,
        snowflake: SnowflakeResource,
    ) -> MaterializeResult:
        """The dataset's Snowflake table loaded, with its keys checked."""

        stage_name = table_config.stage
        table_name = table_config.table
        with snowflake.get_connection() as conn:
            sf = _snowflake_ops.SnowflakeOps(context, conn)
            if spec.merges:
                sf.merge_into_table(
                    table_name,
                    stage_name,
                    column_name=spec.column_name,
                    unique_key=spec.unique_key,
                )
            else:
                sf.atomic_copy_into_table(
                    table_name,
                    stage_name,
                    column_name=spec.column_name,
                    unique_key=spec.unique_key,
                )
            duplicate_count = sf.count_duplicates(
                table_name,
                column_name=spec.column_name,
                unique_key=spec.unique_key,
            )
            row_count = sf.row_count(table_name)
        # The table's total, not this run's contribution. A merge leaves
        # rows the stage never held, so phrasing it as rows loaded would
        # tell a prod-support engineer the whole history came from this
        # stage. The rebuild path happens to make the two equal.
        context.log.info(
            "Loaded %s from stage %s; the table now holds %s rows",
            table_name,
            stage_name,
            row_count,
        )
        return MaterializeResult(
            metadata={"row_count": row_count},
            check_results=[
                AssetCheckResult(
                    check_name=spec.check_name,
                    passed=duplicate_count == 0,
                    metadata={"duplicate_count": duplicate_count},
                )
            ],
        )

    return load_to_snowflake
