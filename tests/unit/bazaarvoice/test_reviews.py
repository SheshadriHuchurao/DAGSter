# pylint: disable=protected-access
"""Unit tests for the Bazaarvoice asset: page selection, the flag cap, and
the order of a run's steps."""

import datetime
import pathlib
from typing import Any, Iterator
from unittest import mock

import pytest

import dagster
from sharkninja.bazaarvoice import _api, _constants
from sharkninja.bazaarvoice.assets import reviews

_CA = _constants.REGIONS[2]
_RUN_ID = "run-1"
_DAY = "2026-11-19"
_SNOWFLAKE_NOW = datetime.datetime(2026, 11, 19, 11, 20, tzinfo=datetime.UTC)
# Two rows that the run lists to flag: (review_id, product_id, reference_sku).
_STAGED = (("R1", "AE1051C", "AE1051C"), ("R2", "OLD", "AE1051C"))


class TestFlagCap:
    """Tests for the most rows that one run may flag."""

    def test_no_cap_in_the_config_uses_the_default(self) -> None:
        """A scheduled run sets no cap."""
        cap = reviews.flag_cap(reviews.ReviewsConfig(), {"A": 9000, "B": 999})

        assert cap == 499

    def test_an_explicit_cap_wins(self) -> None:
        """The one-off clean-up sets a larger cap."""
        config = reviews.ReviewsConfig(mode="full", max_flagged_rows=600000)

        assert reviews.flag_cap(config, {"A": 10}) == 600000

    def test_zero_flags_no_row(self) -> None:
        """Any row to flag then fails the run with the count."""
        config = reviews.ReviewsConfig(mode="full", max_flagged_rows=0)

        assert reviews.flag_cap(config, {"A": 10}) == 0

    def test_a_negative_cap_is_rejected_before_any_work(self) -> None:
        """A negative cap has no meaning. A retry would fail the same way."""
        with pytest.raises(dagster.Failure, match="0 or more") as error:
            reviews.validate_config(reviews.ReviewsConfig(max_flagged_rows=-1))

        assert not error.value.allow_retries


class TestPartitionSpan:
    """Tests for the name of a run's partition range."""

    def test_one_day_is_its_key(self) -> None:
        """A scheduled run loads one day."""
        assert reviews._partition_span(_context()) == _DAY

    def test_a_backfill_range_names_both_ends(self) -> None:
        """A single-run backfill covers many days."""
        context = _context()
        context.partition_key_range = dagster.PartitionKeyRange(
            "2019-01-01", _DAY
        )

        assert reviews._partition_span(context) == f"2019-01-01_{_DAY}"


class TestIncrementalRun:
    """Tests for a run with no config: a backfill or a manual run."""

    def test_loads_changed_reviews_and_checks_no_page(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """The run never reads counts or flags a row."""
        _copy_counts(client, 3)

        metadata = _materialize(reviews.ReviewsConfig())

        client.create_tables.assert_called_once_with(_CA)
        client.merge_into_table.assert_called_once_with(_CA, _RUN_ID)
        client.clear_landing_table.assert_called_once_with(_CA, _RUN_ID)
        client.select_page_review_counts.assert_not_called()
        client.stage_removed_reviews.assert_not_called()
        api["complete"].assert_not_called()
        assert metadata["incremental_rows_loaded"] == 3
        assert metadata["destination"] == f"DATA_LAKE.{_CA.table}"

    def test_files_sit_under_the_run_id(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """Two runs of the same day never share an S3 path."""
        _copy_counts(client, 3)
        s3_resource = _s3_with_one_file()

        _materialize(reviews.ReviewsConfig(), s3_resource)

        stage_path = client.copy_into_landing_table.call_args.args[1]
        assert stage_path == f"{_DAY}/{_RUN_ID}/incremental"
        output_dir = api["changed"].call_args.kwargs["output_dir"]
        assert output_dir == pathlib.Path(
            _CA.local_dir, _DAY, _RUN_ID, "incremental"
        )
        assert _deleted_keys(s3_resource) == [
            f"{_CA.s3_prefix}/{_DAY}/{_RUN_ID}/incremental/reviews.json"
        ]

    @pytest.mark.usefixtures("api")
    def test_a_short_copy_stops_before_the_merge(
        self, client: mock.MagicMock
    ) -> None:
        """The run rejects an incomplete COPY before the MERGE."""
        _copy_counts(client, 2)
        s3_resource = _s3_with_one_file()

        with pytest.raises(RuntimeError, match="COPY loaded 2 of the 3"):
            _materialize(reviews.ReviewsConfig(), s3_resource)

        client.merge_into_table.assert_not_called()
        client.clear_landing_table.assert_called_once_with(_CA, _RUN_ID)
        assert _deleted_keys(s3_resource) == [
            f"{_CA.s3_prefix}/{_DAY}/{_RUN_ID}/incremental/reviews.json"
        ]


class TestCheckRun:
    """Tests for a scheduled run that also checks the pages."""

    def test_pulls_mismatched_pages_then_flags_missing_rows(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """The run pulls the pages whose count differs, then flags."""
        _copy_counts(client, 3, 449)

        metadata = _materialize(reviews.ReviewsConfig(mode="check"))

        product_ids, absent_ids = api["complete"].call_args.args[1:3]
        assert product_ids == ["AE1051C", "OK"]
        assert not absent_ids
        reconcile_path = client.copy_into_landing_table.call_args.args[1]
        assert reconcile_path == f"{_DAY}/{_RUN_ID}/reconcile"
        client.flag_removed_reviews.assert_called_once_with(_CA)
        assert client.clear_landing_table.call_count == 2
        assert metadata["mismatched_products"] == 2
        assert metadata["rows_flagged"] == 2
        assert metadata["flag_cap"] == _constants.MIN_FLAGGED_ROWS_CAP

    @pytest.mark.usefixtures("api")
    def test_steps_run_in_order(self, client: mock.MagicMock) -> None:
        """The incremental load lands before the counts that judge pages."""
        _copy_counts(client, 3, 449)

        _materialize(reviews.ReviewsConfig(mode="check"))

        steps = [
            name
            for name, _, _ in client.mock_calls
            if name
            in {
                "merge_into_table",
                "clear_landing_table",
                "select_page_review_counts",
                "select_current_time",
                "stage_removed_reviews",
                "select_staged_removals",
                "flag_removed_reviews",
            }
        ]
        assert steps == [
            "merge_into_table",
            "clear_landing_table",
            "select_page_review_counts",
            "select_current_time",
            "merge_into_table",
            "stage_removed_reviews",
            "select_staged_removals",
            "flag_removed_reviews",
            "clear_landing_table",
        ]

    def test_the_cut_off_is_read_before_the_pull(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """The check excludes rows that another run loads during the pull."""
        _copy_counts(client, 3, 449)
        order: list[str] = []

        def _cut_off() -> datetime.datetime:
            order.append("cut-off")
            return _SNOWFLAKE_NOW

        def _pull(*_: Any) -> _api.WrittenReviews:
            order.append("pull")
            return _api.WrittenReviews(rows=449, products=1)

        client.select_current_time.side_effect = _cut_off
        api["complete"].side_effect = _pull

        _materialize(reviews.ReviewsConfig(mode="check"))

        assert order == ["cut-off", "pull"]
        assert client.stage_removed_reviews.call_args.args[2] == (
            _SNOWFLAKE_NOW
        )

    def test_nothing_to_check_skips_the_pull(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """When every page count matches the API, the run does no extra work."""
        _copy_counts(client, 3)
        client.select_page_review_counts.return_value = {
            "AE1051C": 448,
            "OK": 1,
        }

        metadata = _materialize(reviews.ReviewsConfig(mode="check"))

        api["complete"].assert_not_called()
        client.stage_removed_reviews.assert_not_called()
        assert metadata["rows_flagged"] == 0

    def test_rows_that_the_api_still_shows_are_kept(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """The run removes a row from the list when its page still shows it."""
        _copy_counts(client, 3, 449)
        api["shown"].return_value = {_STAGED[0]}

        _materialize(reviews.ReviewsConfig(mode="check"))

        assert api["shown"].call_args.args[:2] == ("passkey", list(_STAGED))
        client.unstage_removals.assert_called_once_with(_CA, {_STAGED[0]})
        client.flag_removed_reviews.assert_called_once_with(_CA)

    def test_a_lookup_error_flags_nothing(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """An API error during the check fails the run before the flag."""
        _copy_counts(client, 3, 449)
        api["shown"].side_effect = RuntimeError("API down")

        with pytest.raises(RuntimeError, match="API down"):
            _materialize(reviews.ReviewsConfig(mode="check"))

        client.flag_removed_reviews.assert_not_called()
        assert client.clear_landing_table.call_count == 2

    def test_a_short_unstage_flags_nothing(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """The run must not flag a live row that stays on the list."""
        _copy_counts(client, 3, 449)
        api["shown"].return_value = {_STAGED[0]}
        client.unstage_removals.return_value = 0

        with pytest.raises(RuntimeError, match="Removed 0 of the 1"):
            _materialize(reviews.ReviewsConfig(mode="check"))

        client.flag_removed_reviews.assert_not_called()

    def test_no_row_to_flag_makes_no_lookup(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """An empty list needs no API request."""
        _copy_counts(client, 3, 449)
        client.stage_removed_reviews.return_value = 0

        _materialize(reviews.ReviewsConfig(mode="check"))

        api["shown"].assert_not_called()

    def test_most_pages_skipped_fails_after_the_flag(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """The verified pages still load and flag. The failure raises the
        alert."""
        scan = _scan({f"P{i}": 1 for i in range(20)})
        api["changed"].return_value = _api.IncrementalFetch(
            scan=scan, written=_api.WrittenReviews(rows=3, products=1)
        )
        api["complete"].return_value = _api.WrittenReviews(rows=9, products=5)
        _copy_counts(client, 3, 9)

        with pytest.raises(dagster.Failure, match="Skipped 15 of 20"):
            _materialize(reviews.ReviewsConfig(mode="check"))

        client.flag_removed_reviews.assert_called_once_with(_CA)

    def test_over_the_cap_fails_and_flags_nothing(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """A glitch must not hide good reviews. The run fails before it
        asks the API about each row."""
        _copy_counts(client, 3, 449)
        client.stage_removed_reviews.return_value = 400000

        with pytest.raises(dagster.Failure, match="400000 rows") as error:
            _materialize(reviews.ReviewsConfig(mode="check"))

        api["shown"].assert_not_called()
        client.flag_removed_reviews.assert_not_called()
        assert client.clear_landing_table.call_count == 2
        assert not error.value.allow_retries

    def test_an_unstable_scan_marks_no_absent_product(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """A moving catalog can hide a product that is still on sale."""
        _copy_counts(client, 3, 449)
        client.select_page_review_counts.return_value = {"GONE": 4}
        api["changed"].return_value = _api.IncrementalFetch(
            scan=_scan({"AE1051C": 448}, stable=False),
            written=_api.WrittenReviews(rows=3, products=1),
        )

        _materialize(reviews.ReviewsConfig(mode="check"))

        assert not api["complete"].call_args.args[2]

    def test_full_pulls_every_page(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """The Sunday run checks pages whose count still matches."""
        _copy_counts(client, 3, 449)
        client.select_page_review_counts.return_value = {
            "AE1051C": 448,
            "OK": 1,
        }

        metadata = _materialize(reviews.ReviewsConfig(mode="full"))

        assert api["complete"].call_args.args[1] == ["AE1051C", "OK"]
        assert metadata["mismatched_products"] == 0


class TestAsset:
    """Tests for the asset that wraps a region's run."""

    @pytest.mark.usefixtures("api")
    def test_a_backfill_range_never_calls_the_io_manager(
        self, client: mock.MagicMock
    ) -> None:
        """A single-run backfill covers many partitions. The IO manager
        cannot store one value for them, so the asset must not give one."""
        _copy_counts(client, 3)

        result = dagster.materialize(
            [_ca_asset()],
            tags={
                "dagster/asset_partition_range_start": "2026-10-30",
                "dagster/asset_partition_range_end": "2026-11-01",
            },
            resources={
                "new_s3_resource": mock.MagicMock(),
                "snowflake": _snowflake_resource(),
                "io_manager": dagster.IOManagerDefinition.hardcoded_io_manager(
                    _NoStoreIOManager()
                ),
            },
        )

        assert result.success
        events = result.get_asset_materialization_events()
        assert len(events) == 3
        span = events[0].materialization.metadata["partition_span"].value
        assert span == "2026-10-30_2026-11-01"

    def test_materializes_and_removes_local_files(
        self, client: mock.MagicMock, api: dict[str, mock.MagicMock]
    ) -> None:
        """The run records its metadata and keeps no file on the worker."""
        _copy_counts(client, 3)
        written_dirs: list[pathlib.Path] = []
        incremental = api["changed"].return_value

        def _write(
            output_dir: pathlib.Path, **_: Any
        ) -> _api.IncrementalFetch:
            output_dir.mkdir(parents=True)
            (output_dir / "reviews_00000.json").write_text("[]")
            written_dirs.append(output_dir)
            return incremental

        api["changed"].side_effect = _write

        result = dagster.materialize(
            [_ca_asset()],
            # A past day, so the key exists whatever today's date is.
            partition_key="2026-11-01",
            resources={
                "new_s3_resource": mock.MagicMock(),
                "snowflake": _snowflake_resource(),
            },
        )

        assert result.success
        [event] = result.get_asset_materialization_events()
        metadata = event.materialization.metadata
        assert metadata["mode"].value == "incremental"
        assert written_dirs
        assert not written_dirs[0].parent.exists()


def _scan(
    totals: dict[str, int],
    changed: list[str] | None = None,
    stable: bool = True,
) -> _api.CatalogScan:
    return _api.CatalogScan(
        review_totals=totals, changed=changed or [], is_stable=stable
    )


def _context() -> mock.MagicMock:
    """A run context for one day of the CA partition."""
    context = mock.MagicMock()
    context.run.run_id = _RUN_ID
    context.partition_key_range = dagster.PartitionKeyRange(_DAY, _DAY)
    context.partition_time_window = dagster.TimeWindow(
        datetime.datetime(2026, 11, 19, tzinfo=datetime.UTC),
        datetime.datetime(2026, 11, 20, tzinfo=datetime.UTC),
    )
    return context


class _NoStoreIOManager(dagster.IOManager):
    """Fails the run when Dagster asks it to store or load a value."""

    def handle_output(self, context: dagster.OutputContext, obj: Any) -> None:
        del context, obj
        raise AssertionError("The asset gave a value to the IO manager")

    def load_input(self, context: dagster.InputContext) -> Any:
        del context
        raise AssertionError("The asset asked the IO manager for a value")


def _snowflake_resource() -> mock.MagicMock:
    resource = mock.MagicMock()
    connection = resource.get_connection.return_value.__enter__.return_value
    connection.database = "DATA_LAKE"
    return resource


@pytest.fixture(name="client")
def _client() -> Iterator[mock.MagicMock]:
    """A Snowflake client double with a matching COPY count by default."""
    with mock.patch(
        "sharkninja.bazaarvoice._snowflake.Client"
    ) as client_class:
        client = client_class.return_value
        client.merge_into_table.return_value = (1, 0)
        client.select_page_review_counts.return_value = {"AE1051C": 345}
        client.select_current_time.return_value = _SNOWFLAKE_NOW
        client.stage_removed_reviews.return_value = 2
        client.flag_removed_reviews.return_value = 2
        client.select_staged_removals.return_value = list(_STAGED)
        client.unstage_removals.return_value = 1
        yield client


@pytest.fixture(name="api")
def _api_doubles() -> Iterator[dict[str, mock.MagicMock]]:
    """API doubles: one changed product, then a complete pull of one page."""
    incremental = _api.IncrementalFetch(
        scan=_scan({"AE1051C": 448, "OK": 1}, changed=["AE1051C"]),
        written=_api.WrittenReviews(rows=3, products=1),
    )
    with mock.patch(
        "sharkninja.bazaarvoice._api.fetch_reviews_modified_between",
        return_value=incremental,
    ) as fetch_changed, mock.patch(
        "sharkninja.bazaarvoice._api.fetch_complete_reviews",
        return_value=_api.WrittenReviews(rows=449, products=1),
    ) as fetch_complete, mock.patch(
        "sharkninja.bazaarvoice._api.find_reviews_on_pages",
        return_value=set(),
    ) as find_shown:
        yield {
            "changed": fetch_changed,
            "complete": fetch_complete,
            "shown": find_shown,
        }


@pytest.fixture(autouse=True)
def _environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """The passkey env var, and a scratch directory."""
    monkeypatch.setenv(_CA.api_key_env_var, "passkey")
    monkeypatch.chdir(tmp_path)


def _materialize(
    config: reviews.ReviewsConfig, s3_resource: mock.MagicMock | None = None
) -> dict[str, Any]:
    run = reviews._RegionRun(
        _CA, _context(), s3_resource or mock.MagicMock(), _snowflake_resource()
    )
    return run.materialize(config)


def _copy_counts(client: mock.MagicMock, *counts: int) -> None:
    client.copy_into_landing_table.side_effect = list(counts)


def _s3_with_one_file() -> mock.MagicMock:
    """An S3 double that lists one review file under each prefix."""
    s3_resource = mock.MagicMock()

    def _pages(**kwargs: str) -> list[dict[str, Any]]:
        return [{"Contents": [{"Key": kwargs["Prefix"] + "reviews.json"}]}]

    paginator = s3_resource.get_client.return_value.get_paginator.return_value
    paginator.paginate.side_effect = _pages
    return s3_resource


def _deleted_keys(s3_resource: mock.MagicMock) -> list[str]:
    """The S3 keys that the run deleted, each from the review bucket."""
    delete = s3_resource.get_client.return_value.delete_object
    assert all(
        call.kwargs["Bucket"] == reviews.common_constants.NEW_AWS_BUCKET
        for call in delete.call_args_list
    )
    return [call.kwargs["Key"] for call in delete.call_args_list]


def _ca_asset() -> dagster.AssetsDefinition:
    """The CA asset, found by its key."""
    [asset] = [
        asset
        for asset in reviews.all_assets
        if asset.key.to_user_string() == _CA.asset_name
    ]
    return asset
