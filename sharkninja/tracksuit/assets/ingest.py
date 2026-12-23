"""Dagster assets for the Tracksuit pipeline.

Each asset loads one endpoint for a wave: one JSON file per view to S3, then
one append to Snowflake.
"""

import dataclasses
import datetime
import io
import json
import types
from collections.abc import Callable
from typing import Any, cast

import dagster_snowflake
from dagster_aws import s3

import dagster
from sharkninja.common import constants as common_constants
from sharkninja.common import division, env_id, utils

from .. import _api, _constants, _requests, _snowflake

ROW_COUNT_CHECK = "expected_rows"
TOKEN_EXPIRY_CHECK = "token_expiry"
_LISTED_MISMATCHES = 20

Row = dict[str, Any]
Builder = Callable[
    [str, _requests.Details, datetime.date], list[_requests.Request]
]


def asset_name(endpoint: _constants.Endpoint) -> str:
    """The asset key of an endpoint."""
    return f"{_constants.GROUP_NAME}_{endpoint.name}"


@dagster.asset(
    name=asset_name(_constants.CATEGORY_VIEWS),
    partitions_def=_constants.PARTITIONS_DEF,
    pool=_constants.POOL,
    compute_kind=common_constants.SNOWFLAKE,
    check_specs=[
        dagster.AssetCheckSpec(
            TOKEN_EXPIRY_CHECK, asset=asset_name(_constants.CATEGORY_VIEWS)
        )
    ],
)
def tracksuit_category_views(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: s3.S3Resource,
) -> dagster.MaterializeResult:
    """The Tracksuit category views, with their country, category and brand."""
    token = _token()
    run = _Run.of(context)
    views = _views(_api.Client(token, context.log))
    writer = _S3Writer(new_s3_resource, _constants.CATEGORY_VIEWS, run)
    writer.write("views", [_row(run, view, str(view["id"])) for view in views])
    loaded = _load(context, _constants.CATEGORY_VIEWS, writer, snowflake)
    return dagster.MaterializeResult(
        metadata={"views": len(views), "rows_loaded": loaded},
        check_results=[_token_check(token)],
    )


@dagster.asset(
    name=asset_name(_constants.CATEGORY_VIEW_DETAILS),
    partitions_def=_constants.PARTITIONS_DEF,
    pool=_constants.POOL,
    compute_kind=common_constants.SNOWFLAKE,
    deps=[tracksuit_category_views],
)
def tracksuit_category_view_details(
    context: dagster.AssetExecutionContext,
    snowflake: dagster_snowflake.SnowflakeResource,
    new_s3_resource: s3.S3Resource,
) -> dagster.MaterializeResult:
    """The metadata of each Tracksuit category view.

    It is the only source of the hero brand flag.
    """
    run = _Run.of(context)
    details = _view_details(_api.Client(_token(), context.log))
    writer = _S3Writer(new_s3_resource, _constants.CATEGORY_VIEW_DETAILS, run)
    writer.write(
        "details", [_row(run, body, view_id) for view_id, body in details]
    )
    loaded = _load(
        context, _constants.CATEGORY_VIEW_DETAILS, writer, snowflake
    )
    return dagster.MaterializeResult(
        metadata={"views": len(details), "rows_loaded": loaded}
    )


def build_endpoint_asset(
    endpoint: _constants.Endpoint, builder: Builder, upstream: str
) -> dagster.AssetsDefinition:
    """Builds the asset that loads one data endpoint for a wave."""
    name = asset_name(endpoint)

    @dagster.asset(
        name=name,
        partitions_def=_constants.PARTITIONS_DEF,
        pool=_constants.POOL,
        compute_kind=common_constants.SNOWFLAKE,
        # A failed asset stops the assets after it.
        deps=[upstream],
        check_specs=[dagster.AssetCheckSpec(ROW_COUNT_CHECK, asset=name)],
        description=(
            f"Tracksuit {endpoint.name} rows of every window that ends at "
            f"the wave, appended to {endpoint.table_name}."
        ),
    )
    def endpoint_asset(
        context: dagster.AssetExecutionContext,
        snowflake: dagster_snowflake.SnowflakeResource,
        new_s3_resource: s3.S3Resource,
    ) -> dagster.MaterializeResult:
        """Tracksuit rows of one endpoint for one wave."""
        run = _Run.of(context)
        client = _api.Client(_token(), context.log)
        writer = _S3Writer(new_s3_resource, endpoint, run)
        checker = _RowChecker()
        # Each asset reads the metadata itself, so it can run on its own.
        for view_id, view_details in _view_details(client):
            calls = builder(view_id, view_details, run.wave)
            bodies = client.fetch(calls)
            if endpoint is _constants.FUNNEL:
                _require_release(view_id, bodies, run.wave)
            rows = _rows(run, calls, bodies, checker)
            context.log.info(
                "Fetched %d %s rows for view %s in %d calls",
                len(rows),
                endpoint.name,
                view_id,
                len(calls),
            )
            writer.write(view_id, rows)
        loaded = _load(context, endpoint, writer, snowflake)
        return dagster.MaterializeResult(
            metadata={
                "calls": checker.calls,
                "rows_loaded": loaded,
                "mismatched_calls": len(checker.mismatches),
            },
            check_results=[checker.result(context)],
        )

    return endpoint_asset


@dataclasses.dataclass(frozen=True)
class _Run:
    """The context that every row of one run carries."""

    wave: datetime.date
    run_id: str
    retrieved_at: str

    @classmethod
    def of(cls, context: dagster.AssetExecutionContext) -> "_Run":
        """The run context of an asset execution."""
        return cls(
            wave=datetime.date.fromisoformat(context.partition_key),
            run_id=context.run_id,
            retrieved_at=datetime.datetime.now(datetime.UTC).isoformat(),
        )


class _S3Writer:
    """Writes the files of one endpoint and run to their own S3 folder."""

    def __init__(
        self,
        s3_resource: s3.S3Resource,
        endpoint: _constants.Endpoint,
        run: _Run,
    ) -> None:
        self.bucket = common_constants.NEW_AWS_BUCKET
        # Each run has its own folder, so runs cannot mix their files.
        self.folder = f"{endpoint.name}/{run.wave.isoformat()}/{run.run_id}"
        self.row_count = 0
        self.file_count = 0
        self._s3_resource = s3_resource

    @property
    def prefix(self) -> str:
        """The S3 key prefix of the folder."""
        return f"{_stage_prefix()}/{self.folder}"

    def write(self, name: str, rows: list[Row]) -> None:
        """Uploads rows as one JSON array file. It writes no file for none."""
        if not rows:
            return
        key = f"{self.prefix}/{name}.json"
        body = io.BytesIO(json.dumps(rows, ensure_ascii=False).encode())
        file_def = cast(division.FileDef, types.SimpleNamespace(path=key))
        utils.upload_to_s3(self._s3_resource, file_def, body, self.bucket)
        self.row_count += len(rows)
        self.file_count += 1


class _RowChecker:
    """Compares the rows of each call with the rows the call must return."""

    def __init__(self) -> None:
        self.calls = 0
        self.mismatches: list[str] = []

    def add(self, call: _requests.Request, body: _api.Body, rows: int) -> None:
        """Records one call and what is wrong with its rows, if anything."""
        self.calls += 1
        problems = []
        expected = call.expected_rows
        if expected is not None:
            if call.endpoint.exact_rows and rows != expected:
                problems.append(f"{rows} rows, expected {expected}")
            if not call.endpoint.exact_rows and not 0 < rows <= expected:
                problems.append(f"{rows} rows, expected 1 to {expected}")
        resolved = body.get("resolved_period") or {}
        if call.window and (
            _requests.period_date(resolved.get("start"))
            != call.window.start.isoformat()
            or _requests.period_date(resolved.get("end"))
            != call.window.end.isoformat()
        ):
            problems.append(f"Tracksuit returned the window {resolved}")
        if problems:
            self.mismatches.append(
                f"View {call.view_id} {call.params}: {'; '.join(problems)}"
            )

    def result(
        self, context: dagster.AssetExecutionContext
    ) -> dagster.AssetCheckResult:
        """A warning when a call returned other rows than expected."""
        for mismatch in self.mismatches[:_LISTED_MISMATCHES]:
            context.log.warning("Unexpected Tracksuit rows. %s", mismatch)
        return dagster.AssetCheckResult(
            check_name=ROW_COUNT_CHECK,
            passed=not self.mismatches,
            severity=dagster.AssetCheckSeverity.WARN,
            metadata={
                "calls": self.calls,
                "mismatched_calls": len(self.mismatches),
                "first_mismatches": "\n".join(
                    self.mismatches[:_LISTED_MISMATCHES]
                ),
            },
        )


def _views(client: _api.Client) -> list[_api.Body]:
    """The category views that the token can read."""
    views = list(client.get(_constants.VIEWS_PATH).get("items") or [])
    if not views:
        raise dagster.Failure("Tracksuit returned no category views")
    return views


def _view_details(client: _api.Client) -> list[tuple[str, _api.Body]]:
    """The id and the metadata of each category view."""
    calls = [
        _requests.view_details(str(view["id"])) for view in _views(client)
    ]
    bodies = client.fetch(calls)
    return [
        (call.view_id, body) for call, body in zip(calls, bodies, strict=True)
    ]


def _require_release(
    view_id: str, bodies: list[_api.Body], wave: datetime.date
) -> None:
    """Fails the run if a view has no funnel rows for the wave alone.

    Tracksuit can release a wave for different views at different times.
    """
    for body in bodies:
        periods = {
            _requests.period_date(item.get("period_start"))
            for item in body.get("items") or []
        }
        if periods != {wave.isoformat()}:
            raise dagster.Failure(
                f"Tracksuit has not released wave {wave} for view "
                f"{view_id}. The funnel rows are for {sorted(map(str, periods))}"
            )


def _rows(
    run: _Run,
    calls: list[_requests.Request],
    bodies: list[_api.Body],
    checker: _RowChecker,
) -> list[Row]:
    """The table rows of the calls of one view, each call checked."""
    rows: list[Row] = []
    for call, body in zip(calls, bodies, strict=True):
        items = list(body.get("items") or [])
        checker.add(call, body, len(items))
        rows.extend(
            _row(run, item, call.view_id, call, body) for item in items
        )
    return rows


def _row(
    run: _Run,
    item: _api.Body,
    view_id: str,
    call: _requests.Request | None = None,
    body: _api.Body | None = None,
) -> Row:
    """One table row: the API item and the request context."""
    window = call.window if call else None
    resolved = (body or {}).get("resolved_period") or {}
    return {
        "partition_period": run.wave.isoformat(),
        "category_view_id": view_id,
        "requested_start_period": window.start.isoformat() if window else None,
        "requested_end_period": window.end.isoformat() if window else None,
        "resolved_start_period": _requests.period_date(resolved.get("start")),
        "resolved_end_period": _requests.period_date(resolved.get("end")),
        "smoothing": call.smoothing if call else None,
        "metric": call.metric if call else None,
        "filters": list(call.filters) if call and call.filters else None,
        "item": item,
        "_retrieved_at": run.retrieved_at,
        "_run_id": run.run_id,
    }


def _load(
    context: dagster.AssetExecutionContext,
    endpoint: _constants.Endpoint,
    writer: _S3Writer,
    snowflake: dagster_snowflake.SnowflakeResource,
) -> int:
    """Appends the run's files to the endpoint's table.

    Raises if the table has other rows for the run than the files have.
    """
    database = dagster.EnvVar("SNOWFLAKE_DATABASE").get_value()
    target = f"{database}.{endpoint.table_name}"
    with snowflake.get_connection() as connection:
        client = _snowflake.Client(context.log, connection)
        # An empty wave still creates the table, so that queries on it work.
        client.create_table(endpoint)
        if not writer.row_count:
            context.log.warning(
                "No %s rows to load into %s", endpoint.name, target
            )
            return 0
        context.log.info(
            "Loading %d rows in %d files from s3://%s/%s into %s",
            writer.row_count,
            writer.file_count,
            writer.bucket,
            writer.prefix,
            target,
        )
        client.create_stage_from_env_vars(
            _stage_prefix(), _constants.STAGE_NAME
        )
        loaded = client.copy_run(endpoint, writer.folder, context.run_id)
    if loaded != writer.row_count:
        raise RuntimeError(
            f"{target} has {loaded} rows for run {context.run_id}, but the "
            f"files have {writer.row_count}"
        )
    context.log.info("Loaded %d rows into %s", loaded, target)
    return loaded


def _token() -> str:
    """The Tracksuit token. The client fails when it is not set."""
    return dagster.EnvVar(_constants.TOKEN_ENV_VAR).get_value() or ""


def _token_check(token: str) -> dagster.AssetCheckResult:
    """A warning when the token expires soon or has no expiry time."""
    expires_at = _api.token_expires_at(token)
    days_left = (
        (expires_at - datetime.datetime.now(datetime.UTC)).days
        if expires_at
        else None
    )
    return dagster.AssetCheckResult(
        check_name=TOKEN_EXPIRY_CHECK,
        passed=(
            days_left is not None
            and days_left > _constants.TOKEN_EXPIRY_WARNING_DAYS
        ),
        severity=dagster.AssetCheckSeverity.WARN,
        description=(
            "Renew the Tracksuit token before it expires. An admin user "
            "makes a new token in Tracksuit."
        ),
        metadata={
            "expires_at": expires_at.isoformat() if expires_at else "unknown",
            "days_left": days_left if days_left is not None else -1,
        },
    )


def _stage_prefix() -> str:
    """The S3 prefix of the stage. Each environment has its own prefix."""
    return f"{env_id.path.as_posix()}/{_constants.S3_PREFIX}"


def _endpoint_assets() -> list[dagster.AssetsDefinition]:
    """The data endpoint assets, each after the one before it."""
    builders: list[tuple[_constants.Endpoint, Builder]] = [
        (_constants.FUNNEL, _requests.funnel),
        (_constants.FUNNEL_SIGNIFICANCE, _requests.funnel_significance),
        (
            _constants.CONVERSION_SIGNIFICANCE,
            _requests.conversion_significance,
        ),
        (_constants.STATEMENTS, _requests.statements),
        (_constants.PROFILE, _requests.profile),
    ]
    upstream = asset_name(_constants.CATEGORY_VIEW_DETAILS)
    assets = []
    for endpoint, builder in builders:
        assets.append(build_endpoint_asset(endpoint, builder, upstream))
        upstream = asset_name(endpoint)
    return assets


# Module-level so utils.AssetLoader can find the assets built by the factory.
endpoint_assets: list[dagster.AssetsDefinition] = _endpoint_assets()
