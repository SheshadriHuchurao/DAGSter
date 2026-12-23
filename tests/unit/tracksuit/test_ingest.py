"""Unit tests for sharkninja.tracksuit.assets.ingest."""

# Tests exercise protected helpers of the module directly.
# pylint: disable=protected-access

import datetime
import json
from collections.abc import Iterator
from typing import Any, cast
from unittest import mock

import pytest

import dagster
from sharkninja.tracksuit import _constants, _requests
from sharkninja.tracksuit.assets import ingest

WAVE = "2026-10-01"
WAVE_DATE = datetime.date.fromisoformat(WAVE)
VIEW_IDS = ("117463", "117464")
ENV = {
    _constants.TOKEN_ENV_VAR: "fake-token",
    "SNOWFLAKE_DATABASE": "FAKE_DB",
}


def _details(view_id: str) -> dict[str, Any]:
    """Small view metadata: 2 brands and 1 sub-category."""
    return {
        "brand_view": view_id,
        "brands": [{"id": "1", "hero": True}, {"id": "2", "hero": False}],
        "funnel_metrics": ["PROMPTED_AWARENESS", "USAGE"],
        "conversion_metrics": ["PROMPTED_AWARENESS-CONSIDERATION"],
        "statement_funnel_metrics": ["PROMPTED_AWARENESS"],
        "statement_metrics": ["Is a brand I love"],
        "dimensions": [{"name": "SUBC", "value": "Hair Dryers"}],
    }


def _body(call: _requests.Request, rows: int | None = None) -> dict[str, Any]:
    """A Tracksuit body with the expected rows and the requested window."""
    count = call.expected_rows if rows is None else rows
    window = call.window
    items: list[dict[str, Any]] = [{"n": index} for index in range(count or 0)]
    if call.endpoint is _constants.FUNNEL and window:
        for item in items:
            item["period_start"] = f"{window.end.isoformat()}T00:00:00Z"
    return {
        "items": items,
        "resolved_period": (
            {
                "start": f"{window.start.isoformat()}T00:00:00Z",
                "end": f"{window.end.isoformat()}T00:00:00Z",
            }
            if window
            else None
        ),
    }


class FakeClient:
    """A Tracksuit client that answers from the requests themselves."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], int] = {}
        self.views = [{"id": view_id} for view_id in VIEW_IDS]

    def get(self, path: str, params: Any = ()) -> dict[str, Any]:
        """The view list."""
        assert path == _constants.VIEWS_PATH and not params
        return {"items": self.views}

    def fetch(self, calls: list[_requests.Request]) -> list[dict[str, Any]]:
        """Metadata for a details call, else rows that match the call."""
        bodies = []
        for call in calls:
            if call.endpoint is _constants.CATEGORY_VIEW_DETAILS:
                bodies.append(_details(call.view_id))
            else:
                key = (call.view_id, json.dumps(call.params))
                bodies.append(_body(call, self.rows.get(key)))
        return bodies


@pytest.fixture(name="fake_client")
def fixture_fake_client() -> Iterator[FakeClient]:
    """The fake client, used in place of the real one."""
    client = FakeClient()
    with mock.patch.object(ingest._api, "Client", return_value=client):
        yield client


@pytest.fixture(name="mock_env", autouse=True)
def fixture_mock_env() -> Iterator[mock.MagicMock]:
    """Environment variables with fake values."""
    with mock.patch.object(ingest.dagster, "EnvVar") as mock_envvar:
        mock_envvar.side_effect = lambda name: mock.MagicMock(
            get_value=mock.MagicMock(return_value=ENV.get(name))
        )
        yield mock_envvar


@pytest.fixture(name="mock_bucket", autouse=True)
def fixture_mock_bucket() -> Iterator[None]:
    """The shared S3 bucket, with a fake name."""
    with mock.patch.object(
        ingest.common_constants, "NEW_AWS_BUCKET", "fake-bucket"
    ):
        yield


@pytest.fixture(name="snowflake_client")
def fixture_snowflake_client() -> Iterator[mock.MagicMock]:
    """The Snowflake client. It reports the rows that the run wrote."""
    with mock.patch.object(ingest._snowflake, "Client") as mock_class:
        yield mock_class.return_value


@pytest.fixture(name="s3")
def fixture_s3() -> mock.MagicMock:
    """The S3 resource."""
    return mock.MagicMock()


def _uploads(s3: mock.MagicMock) -> dict[str, list[dict[str, Any]]]:
    """The rows of each uploaded file, by S3 key."""
    client = s3.get_client.return_value
    return {
        c.args[2]: json.loads(c.args[0].getvalue())
        for c in client.upload_fileobj.call_args_list
    }


def _materialize(
    asset: dagster.AssetsDefinition,
    s3: mock.MagicMock,
    snowflake_client: mock.MagicMock,
    partition_key: str = WAVE,
) -> dagster.MaterializeResult:
    """Runs an asset for a wave, with the copy reporting every row."""
    snowflake_client.copy_run.side_effect = lambda *_: sum(
        len(rows) for rows in _uploads(s3).values()
    )
    context = dagster.build_asset_context(partition_key=partition_key)
    return cast(
        dagster.MaterializeResult,
        asset(context=context, snowflake=mock.MagicMock(), new_s3_resource=s3),
    )


def _asset(endpoint: _constants.Endpoint) -> dagster.AssetsDefinition:
    """The endpoint asset of an endpoint."""
    return next(
        asset
        for asset in ingest.endpoint_assets
        if asset.key.path[-1] == ingest.asset_name(endpoint)
    )


@pytest.mark.usefixtures("fake_client")
class TestEndpointAsset:
    """Tests for the data endpoint assets."""

    def test_writes_one_file_per_view_and_loads_it(
        self, s3: mock.MagicMock, snowflake_client: mock.MagicMock
    ) -> None:
        """Each view gets a file in the run folder. One COPY loads them."""
        result = _materialize(_asset(_constants.FUNNEL), s3, snowflake_client)
        uploads = _uploads(s3)
        assert sorted(uploads) == [
            f"{ingest._stage_prefix()}/funnel/{WAVE}/EPHEMERAL/{view}.json"
            for view in VIEW_IDS
        ]
        assert {len(rows) for rows in uploads.values()} == {12 * 4}
        snowflake_client.create_table.assert_called_once_with(
            _constants.FUNNEL
        )
        snowflake_client.create_stage_from_env_vars.assert_called_once_with(
            ingest._stage_prefix(), _constants.STAGE_NAME
        )
        snowflake_client.copy_run.assert_called_once_with(
            _constants.FUNNEL, f"funnel/{WAVE}/EPHEMERAL", "EPHEMERAL"
        )
        assert result.metadata == {
            "calls": 24,
            "rows_loaded": 96,
            "mismatched_calls": 0,
        }
        assert result.check_results[0].passed
        upload = s3.get_client.return_value.upload_fileobj.call_args
        assert upload.args[1] == "fake-bucket"

    def test_rows_carry_the_request_context(
        self, s3: mock.MagicMock, snowflake_client: mock.MagicMock
    ) -> None:
        """A row has the item, its window, its options and the run.

        The latest sub-category window is the 3-wave one.
        """
        _materialize(_asset(_constants.STATEMENTS), s3, snowflake_client)
        rows = [row for rows in _uploads(s3).values() for row in rows]
        subc = next(row for row in rows if row["filters"])
        assert subc == {
            "partition_period": WAVE,
            "category_view_id": "117463",
            "requested_start_period": "2026-08-01",
            "requested_end_period": WAVE,
            "resolved_start_period": "2026-08-01",
            "resolved_end_period": WAVE,
            "smoothing": None,
            "metric": "PROMPTED_AWARENESS",
            "filters": ["SUBC:Hair Dryers"],
            "item": {"n": 0},
            "_retrieved_at": subc["_retrieved_at"],
            "_run_id": "EPHEMERAL",
        }
        assert datetime.datetime.fromisoformat(subc["_retrieved_at"]).tzinfo

    def test_fails_when_the_table_has_other_rows_than_the_files(
        self, s3: mock.MagicMock, snowflake_client: mock.MagicMock
    ) -> None:
        """A load that lost or added rows fails the asset."""
        context = dagster.build_asset_context(partition_key=WAVE)
        snowflake_client.copy_run.return_value = 1
        with pytest.raises(RuntimeError, match="has 1 rows"):
            _asset(_constants.FUNNEL)(
                context=context, snowflake=mock.MagicMock(), new_s3_resource=s3
            )

    def test_fails_before_loading_when_a_view_is_not_released(
        self,
        fake_client: FakeClient,
        s3: mock.MagicMock,
        snowflake_client: mock.MagicMock,
    ) -> None:
        """A view with no funnel rows shows an unreleased wave."""
        probe = _requests.funnel("117464", _details("117464"), WAVE_DATE)[0]
        fake_client.rows[("117464", json.dumps(probe.params))] = 0
        with pytest.raises(dagster.Failure, match="not released"):
            _materialize(_asset(_constants.FUNNEL), s3, snowflake_client)
        assert list(_uploads(s3)) == [
            f"{ingest._stage_prefix()}/funnel/{WAVE}/EPHEMERAL/117463.json"
        ]
        snowflake_client.copy_run.assert_not_called()

    def test_warns_when_a_call_returns_other_rows(
        self,
        fake_client: FakeClient,
        s3: mock.MagicMock,
        snowflake_client: mock.MagicMock,
    ) -> None:
        """Fewer rows than expected fail the warning check, not the run."""
        call = _requests.statements("117463", _details("117463"), WAVE_DATE)[0]
        fake_client.rows[("117463", json.dumps(call.params))] = 0
        result = _materialize(
            _asset(_constants.STATEMENTS), s3, snowflake_client
        )
        check = result.check_results[0]
        assert not check.passed
        assert check.severity == dagster.AssetCheckSeverity.WARN
        assert check.metadata["mismatched_calls"].value == 1
        assert "0 rows, expected 2" in str(
            check.metadata["first_mismatches"].value
        )

    def test_profile_may_return_fewer_rows_but_not_none(
        self,
        fake_client: FakeClient,
        s3: mock.MagicMock,
        snowflake_client: mock.MagicMock,
    ) -> None:
        """Profile excludes unknown brands. An empty call is still wrong."""
        calls = _requests.profile("117463", _details("117463"), WAVE_DATE)
        fake_client.rows[("117463", json.dumps(calls[0].params))] = 1
        fake_client.rows[("117463", json.dumps(calls[1].params))] = 0
        result = _materialize(_asset(_constants.PROFILE), s3, snowflake_client)
        check = result.check_results[0]
        assert check.metadata["mismatched_calls"].value == 1
        assert "0 rows, expected 1 to 2" in str(
            check.metadata["first_mismatches"].value
        )

    def test_skips_the_load_when_there_are_no_rows(
        self, s3: mock.MagicMock, snowflake_client: mock.MagicMock
    ) -> None:
        """The first wave has no earlier wave. Its table still exists."""
        result = _materialize(
            _asset(_constants.FUNNEL_SIGNIFICANCE),
            s3,
            snowflake_client,
            partition_key="2026-04-01",
        )
        assert (result.metadata or {})["rows_loaded"] == 0
        snowflake_client.create_table.assert_called_once_with(
            _constants.FUNNEL_SIGNIFICANCE
        )
        snowflake_client.create_stage_from_env_vars.assert_not_called()
        snowflake_client.copy_run.assert_not_called()


class TestRequireRelease:
    """Tests for _require_release."""

    def test_accepts_rows_of_the_wave(self) -> None:
        """Rows dated at the wave mean Tracksuit has released the wave."""
        body = {"items": [{"period_start": f"{WAVE}T00:00:00Z"}]}
        ingest._require_release("117463", [body], WAVE_DATE)

    def test_rejects_rows_of_another_wave(self) -> None:
        """Tracksuit can move a window end back to its latest wave."""
        body = {"items": [{"period_start": "2026-09-01T00:00:00Z"}]}
        with pytest.raises(dagster.Failure, match="2026-09-01"):
            ingest._require_release("117463", [body], WAVE_DATE)


class TestRowChecker:
    """Tests for _RowChecker."""

    def test_flags_a_window_that_tracksuit_moved(self) -> None:
        """The check flags rows whose window differs from the requested one."""
        call = _requests.funnel("117463", _details("117463"), WAVE_DATE)[0]
        body = _body(call)
        body["resolved_period"]["start"] = "2026-09-01T00:00:00Z"
        checker = ingest._RowChecker()
        checker.add(call, body, len(body["items"]))
        assert checker.calls == 1
        assert "returned the window" in checker.mismatches[0]

    def test_accepts_the_expected_rows(self) -> None:
        """A call with the expected rows and window is fine."""
        call = _requests.funnel("117463", _details("117463"), WAVE_DATE)[0]
        checker = ingest._RowChecker()
        checker.add(call, _body(call), 4)
        assert not checker.mismatches


@pytest.mark.usefixtures("fake_client")
class TestCategoryViews:
    """Tests for the category view assets."""

    def test_views_are_one_row_each(
        self, s3: mock.MagicMock, snowflake_client: mock.MagicMock
    ) -> None:
        """A view row has the view id and no window."""
        with mock.patch.object(
            ingest._api,
            "token_expires_at",
            return_value=datetime.datetime.now(datetime.UTC)
            + datetime.timedelta(days=200),
        ):
            result = _materialize(
                ingest.tracksuit_category_views, s3, snowflake_client
            )
        rows = _uploads(s3)[
            f"{ingest._stage_prefix()}/category_views/{WAVE}/EPHEMERAL/"
            "views.json"
        ]
        assert [row["category_view_id"] for row in rows] == list(VIEW_IDS)
        assert rows[0]["item"] == {"id": "117463"}
        assert rows[0]["requested_start_period"] is None
        assert result.check_results[0].passed

    def test_details_are_one_row_per_view(
        self, s3: mock.MagicMock, snowflake_client: mock.MagicMock
    ) -> None:
        """A details row holds the whole metadata body."""
        _materialize(
            ingest.tracksuit_category_view_details, s3, snowflake_client
        )
        rows = _uploads(s3)[
            f"{ingest._stage_prefix()}/category_view_details/{WAVE}/"
            "EPHEMERAL/details.json"
        ]
        assert [row["item"]["brand_view"] for row in rows] == list(VIEW_IDS)
        snowflake_client.create_table.assert_called_once_with(
            _constants.CATEGORY_VIEW_DETAILS
        )

    def test_fails_when_there_are_no_views(
        self,
        fake_client: FakeClient,
        s3: mock.MagicMock,
        snowflake_client: mock.MagicMock,
    ) -> None:
        """Nothing can load without a view."""
        fake_client.views = []
        with pytest.raises(dagster.Failure, match="no category views"):
            _materialize(ingest.tracksuit_category_views, s3, snowflake_client)


class TestTokenCheck:
    """Tests for _token_check."""

    @pytest.mark.parametrize(
        ("days", "passed"), [(200, True), (31, True), (30, False), (-1, False)]
    )
    def test_warns_before_the_token_expires(
        self, days: int, passed: bool
    ) -> None:
        """The check warns from 30 days before the expiry."""
        expires = datetime.datetime.now(datetime.UTC) + datetime.timedelta(
            days=days, hours=1
        )
        with mock.patch.object(
            ingest._api, "token_expires_at", return_value=expires
        ):
            result = ingest._token_check("fake-token")
        assert result.passed is passed
        assert result.severity == dagster.AssetCheckSeverity.WARN

    def test_warns_when_the_expiry_is_unknown(self) -> None:
        """The check cannot watch a token that has no expiry time."""
        result = ingest._token_check("fake-token")
        assert not result.passed
        assert result.metadata["expires_at"].value == "unknown"


class TestHelpers:
    """Tests for the small helpers."""

    def test_unset_token_fails_before_any_call(
        self, s3: mock.MagicMock, mock_env: mock.MagicMock
    ) -> None:
        """The real client rejects an empty token."""
        mock_env.side_effect = lambda name: mock.MagicMock(
            get_value=mock.MagicMock(return_value=None)
        )
        context = dagster.build_asset_context(partition_key=WAVE)
        with pytest.raises(ValueError, match=_constants.TOKEN_ENV_VAR):
            ingest.tracksuit_category_views(
                context=context, snowflake=mock.MagicMock(), new_s3_resource=s3
            )

    def test_endpoint_assets_run_in_a_chain(self) -> None:
        """Each data asset waits for the one before it."""
        upstream = [
            next(iter(asset.asset_deps[asset.key])).path[-1]
            for asset in ingest.endpoint_assets
        ]
        assert upstream == [
            "tracksuit_category_view_details",
            "tracksuit_funnel",
            "tracksuit_funnel_significance",
            "tracksuit_conversion_significance",
            "tracksuit_statements",
        ]

    def test_assets_share_the_pool_and_partitions(self) -> None:
        """Every asset takes the one pool and the monthly partitions."""
        assets = [
            ingest.tracksuit_category_views,
            ingest.tracksuit_category_view_details,
            *ingest.endpoint_assets,
        ]
        for asset in assets:
            assert asset.op.pool == _constants.POOL
            assert asset.partitions_def == _constants.PARTITIONS_DEF
