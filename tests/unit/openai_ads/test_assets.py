"""Unit tests for the OpenAI Ads insights asset.

They pin the window, the key guards, the S3 path, and the row-count check.
"""

import datetime
import gzip
import json
import logging
from typing import Any
from unittest import mock

import pytest

import dagster
from sharkninja.openai_ads import _constants
from sharkninja.openai_ads.assets import ad_insights
from tests.unit import conftest

_UK = _constants.AD_ACCOUNTS[0]
_YESTERDAY = datetime.date(2026, 10, 4)
_NOW_UTC = datetime.datetime(2026, 10, 5, 11, 0, tzinfo=datetime.timezone.utc)
_READ_AT = datetime.datetime(2026, 10, 5, 10, 58, tzinfo=datetime.timezone.utc)
_FETCHED = ad_insights.FetchedInsights(
    ad_account={"id": "adacct_1", "name": "UK", "currency_code": "GBP"},
    since=datetime.date(2026, 8, 31),
    until=_YESTERDAY,
    records=[{"ad_id": "ad_1"}, {"ad_id": "ad_2"}, {"ad_id": "ad_3"}],
    retrieved_at=_READ_AT,
)
_STAGED = ad_insights.StagedFile(
    path="run-1/f.json.gz", record_count=3, retrieved_at=_READ_AT
)
_LOGGER = logging.getLogger(__name__)
_MODULE = "sharkninja.openai_ads.assets.ad_insights"


class TestAccountAsset:
    """Tests that one run fetches, stages and merges its own read."""

    def test_one_run_carries_its_read_through_every_step(self) -> None:
        """The read is staged under the run's id and merged in the same run.

        A directly invoked asset has no run id, so the test materializes it.
        """
        resources = {
            "snowflake": mock.MagicMock(),
            "new_s3_resource": mock.MagicMock(),
        }
        with mock.patch(
            f"{_MODULE}.fetch_insights", return_value=_FETCHED
        ) as fetch, mock.patch(
            f"{_MODULE}.stage_in_s3", return_value=_STAGED
        ) as stage, mock.patch(
            f"{_MODULE}.merge_into_snowflake", return_value=(1, 1)
        ) as merge:
            result = dagster.materialize_to_memory(
                [ad_insights.build_account_asset(_UK)], resources=resources
            )

        assert fetch.call_args.args[:2] == (_UK, resources["snowflake"])
        assert stage.call_args.args[:4] == (
            _UK,
            _FETCHED,
            result.run_id,
            resources["new_s3_resource"],
        )
        assert merge.call_args.args[:3] == (
            _UK,
            _STAGED,
            resources["snowflake"],
        )
        materialization = result.asset_materializations_for_node(
            _UK.asset_name
        )[0]
        metadata = {
            key: value.value for key, value in materialization.metadata.items()
        }
        assert metadata["window_start"] == _FETCHED.since.isoformat()
        assert metadata["retrieved_at"] == _READ_AT.isoformat()
        assert metadata["rows_inserted"] == metadata["rows_updated"] == 1
        # A row already holding a newer read is kept without failing the run.
        assert metadata["rows_kept_newer"] == 1


class TestFetchInsights:
    """Tests for the API read that starts each account's load."""

    def test_missing_key_fails_before_any_call(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unprovisioned key is named in the error and nothing is called."""
        monkeypatch.delenv(_UK.api_key_env_var, raising=False)
        resource = conftest.build_mock_snowflake_resource()[0]

        with mock.patch(f"{_MODULE}._api") as mock_api, pytest.raises(
            ValueError, match=_UK.api_key_env_var
        ):
            ad_insights.fetch_insights(_UK, resource, _LOGGER)

        mock_api.build_session.assert_not_called()

    def test_key_for_another_market_is_rejected(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A key filed under the wrong market fails on its account's currency."""
        monkeypatch.setenv(_UK.api_key_env_var, "a-key")
        resource = conftest.build_mock_snowflake_resource()[0]

        with mock.patch(f"{_MODULE}._api") as mock_api:
            mock_api.fetch_ad_account.return_value = {
                "id": "adacct_other",
                "currency_code": "USD",
            }
            with pytest.raises(ValueError, match="bills in USD"):
                ad_insights.fetch_insights(_UK, resource, _LOGGER)

        resource.get_connection.assert_not_called()
        mock_api.fetch_ad_insights.assert_not_called()

    @pytest.mark.parametrize(
        "loaded",
        [["adacct_2"], ["adacct_1", "adacct_2"]],
        ids=["other_account", "mixed_accounts"],
    )
    def test_key_for_a_same_currency_market_is_rejected(
        self, monkeypatch: pytest.MonkeyPatch, loaded: list[str]
    ) -> None:
        """Rows of another account in the table fail the key before any read.

        Markets can share a currency, so the currency check passes this key.
        """
        monkeypatch.setenv(_UK.api_key_env_var, "a-key")
        resource = conftest.build_mock_snowflake_resource()[0]

        with mock.patch(f"{_MODULE}._api") as mock_api, mock.patch(
            f"{_MODULE}._snowflake.Client"
        ) as mock_client:
            mock_api.fetch_ad_account.return_value = {
                "id": "adacct_1",
                "currency_code": _UK.currency_code,
            }
            client = mock_client.return_value
            client.loaded_ad_account_ids.return_value = loaded
            with pytest.raises(
                ValueError, match="holds rows of ad account adacct_2$"
            ):
                ad_insights.fetch_insights(_UK, resource, _LOGGER)

        client.loaded_ad_account_ids.assert_called_once_with(_UK.table)
        client.latest_report_date.assert_not_called()
        mock_api.fetch_ad_insights.assert_not_called()

    def test_empty_table_accepts_the_key_for_its_first_load(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A table with no rows has no account yet, so the full history loads."""
        monkeypatch.setenv(_UK.api_key_env_var, "a-key")
        resource = conftest.build_mock_snowflake_resource()[0]

        with mock.patch(f"{_MODULE}._api") as mock_api, mock.patch(
            f"{_MODULE}._snowflake.Client"
        ) as mock_client, mock.patch(
            f"{_MODULE}.timestamp_utils.get_current_time_utc",
            return_value=_NOW_UTC,
        ):
            mock_api.fetch_ad_account.return_value = {
                "id": "adacct_1",
                "currency_code": _UK.currency_code,
                "timezone": "Europe/London",
            }
            mock_api.fetch_ad_insights.return_value = []
            client = mock_client.return_value
            client.loaded_ad_account_ids.return_value = []
            client.latest_report_date.return_value = None

            fetched = ad_insights.fetch_insights(_UK, resource, _LOGGER)

        assert (fetched.since, fetched.until) == (
            _constants.SALES_FIELDS_START_DATE,
            _YESTERDAY,
        )
        mock_api.fetch_ad_insights.assert_called_once()

    def test_fetches_the_window_after_the_newest_loaded_day(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The watermark and the account timezone decide the range fetched."""
        monkeypatch.setenv(_UK.api_key_env_var, "a-key")
        resource = conftest.build_mock_snowflake_resource()[0]
        ad_account = {
            "id": "adacct_1",
            "currency_code": _UK.currency_code,
            "timezone": "Europe/London",
        }
        events: list[str] = []

        def clock() -> datetime.datetime:
            events.append("clock")
            return _NOW_UTC

        def fetch(*_args: Any) -> list[dict[str, Any]]:
            events.append("fetch")
            return _FETCHED.records

        with mock.patch(f"{_MODULE}._api") as mock_api, mock.patch(
            f"{_MODULE}._snowflake.Client"
        ) as mock_client, mock.patch(
            f"{_MODULE}.timestamp_utils.get_current_time_utc",
            side_effect=clock,
        ):
            mock_api.fetch_ad_account.return_value = ad_account
            mock_api.fetch_ad_insights.side_effect = fetch
            mock_client.return_value.loaded_ad_account_ids.return_value = [
                "adacct_1"
            ]
            mock_client.return_value.latest_report_date.return_value = (
                datetime.date(2026, 10, 3)
            )

            fetched = ad_insights.fetch_insights(_UK, resource, _LOGGER)

        # The read is stamped before its first page, so a later-started read
        # always carries the later stamp.
        assert events[-1] == "fetch"
        assert fetched.retrieved_at == _NOW_UTC
        assert fetched.ad_account == ad_account
        assert fetched.records == _FETCHED.records
        mock_api.build_session.assert_called_once_with("a-key")
        mock_client.return_value.create_tables.assert_called_once_with(
            _UK.table
        )
        mock_client.return_value.loaded_ad_account_ids.assert_called_once_with(
            _UK.table
        )
        mock_client.return_value.latest_report_date.assert_called_once_with(
            _UK.table, "adacct_1"
        )
        _session, since, until, _logger = (
            mock_api.fetch_ad_insights.call_args.args
        )
        assert (since, until) == (fetched.since, fetched.until)
        assert until == _YESTERDAY
        assert (until - since).days + 1 == _constants.RESTATEMENT_DAYS


class TestStageInS3:
    """Tests for the run-scoped, gzipped S3 file."""

    def test_writes_one_gzipped_array_under_the_account_prefix(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The file holds every row and its path is unique to the run."""
        monkeypatch.setattr(
            ad_insights.common_constants, "NEW_AWS_BUCKET", "a-bucket"
        )
        s3_resource = mock.MagicMock()

        with mock.patch(
            f"{_MODULE}.timestamp_utils.get_current_time_utc",
            return_value=_NOW_UTC,
        ):
            staged = ad_insights.stage_in_s3(
                _UK, _FETCHED, "run-1", s3_resource, _LOGGER
            )

        body, bucket, key = (
            s3_resource.get_client.return_value.upload_fileobj.call_args.args
        )
        assert bucket == "a-bucket"
        assert key == f"{_UK.s3_prefix}/{staged.path}"
        assert staged.path == (
            f"2026-10-05T11-00-00Z-run-1/{_constants.AD_INSIGHTS_FILE_NAME}"
        )
        assert json.loads(gzip.decompress(body.getvalue())) == (
            _FETCHED.records
        )
        assert staged.record_count == len(_FETCHED.records)
        # The read time travels with the rows, never the upload time.
        assert staged.retrieved_at == _READ_AT


class TestMergeIntoSnowflake:
    """Tests for the MERGE and the completeness check before it."""

    def test_merges_the_staged_file_through_the_account_stage(self) -> None:
        """The stage is at the account prefix. The MERGE reads the run file."""
        resource = conftest.build_mock_snowflake_resource()[0]
        with mock.patch(f"{_MODULE}._snowflake.Client") as mock_client:
            client = mock_client.return_value
            client.count_staged_rows.return_value = 3
            client.merge_ad_insights.return_value = (1, 2)

            counts = ad_insights.merge_into_snowflake(
                _UK, _STAGED, resource, _LOGGER
            )

        client.create_stage_from_env_vars.assert_called_once_with(
            _UK.s3_prefix, _UK.stage
        )
        client.count_staged_rows.assert_called_once_with(
            _UK.stage, _STAGED.path
        )
        client.merge_ad_insights.assert_called_once_with(
            _UK.table, _UK.stage, _STAGED.path, _READ_AT
        )
        assert counts == (1, 2)

    def test_raises_before_merging_when_the_file_is_short(self) -> None:
        """An empty or mis-addressed file fails instead of loading nothing."""
        resource = conftest.build_mock_snowflake_resource()[0]
        with mock.patch(f"{_MODULE}._snowflake.Client") as mock_client:
            mock_client.return_value.count_staged_rows.return_value = 0
            with pytest.raises(RuntimeError, match="3 were staged"):
                ad_insights.merge_into_snowflake(
                    _UK, _STAGED, resource, _LOGGER
                )

        mock_client.return_value.merge_ad_insights.assert_not_called()


class TestReportWindow:
    """Tests for the self-sizing range of report dates."""

    def test_first_load_takes_everything_the_api_serves(self) -> None:
        """An empty account starts at the first day sales fields are served."""
        since, until = ad_insights.report_window(None, _YESTERDAY)

        assert until == _YESTERDAY
        assert since == _constants.SALES_FIELDS_START_DATE

    def test_first_load_is_capped_at_the_history_limit(self) -> None:
        """A first load spans at most MAX_HISTORY_DAYS (the API limit)."""
        yesterday = datetime.date(2033, 1, 1)

        since, until = ad_insights.report_window(None, yesterday)

        assert (until - since).days + 1 == _constants.MAX_HISTORY_DAYS

    def test_routine_run_rereads_the_restatement_window(self) -> None:
        """A daily run re-reads every day conversions can still change."""
        since, until = ad_insights.report_window(
            _YESTERDAY - datetime.timedelta(days=1), _YESTERDAY
        )

        assert (until - since).days + 1 == _constants.RESTATEMENT_DAYS
        assert _constants.RESTATEMENT_DAYS > _constants.ATTRIBUTION_WINDOW_DAYS

    def test_outage_rereads_the_days_still_settling_before_it(self) -> None:
        """The missing days load, and so do the loaded days not yet settled."""
        latest = _YESTERDAY - datetime.timedelta(days=60)

        since, _ = ad_insights.report_window(latest, _YESTERDAY)

        assert since == datetime.date(2026, 7, 3)
        # Loaded days whose restatement window was still open at the outage.
        assert (latest - since).days + 1 == _constants.RESTATEMENT_DAYS - 1

    def test_outage_longer_than_a_year_is_not_capped(self) -> None:
        """A gap past one request's span is loaded and restated in full."""
        yesterday = datetime.date(2028, 6, 1)
        latest = datetime.date(2027, 1, 1)

        since, _ = ad_insights.report_window(latest, yesterday)

        assert since == datetime.date(2026, 11, 29)
        assert (yesterday - since).days + 1 > _constants.MAX_REQUEST_DAYS

    def test_never_starts_before_the_oldest_served_day(self) -> None:
        """A very old watermark is capped where the API stops serving."""
        since, _ = ad_insights.report_window(
            datetime.date(2020, 1, 1), _YESTERDAY
        )

        assert since == _constants.SALES_FIELDS_START_DATE


class TestLastCompleteDay:
    """Tests that report dates follow each ad account's own timezone."""

    @pytest.mark.parametrize(
        ("timezone_name", "expected"),
        [
            # 03:00 UTC is already 5 October in London ...
            ("Europe/London", datetime.date(2026, 10, 4)),
            # ... but still 4 October in Mexico City (UTC-6).
            ("America/Mexico_City", datetime.date(2026, 10, 3)),
        ],
    )
    def test_uses_the_account_timezone(
        self, timezone_name: str, expected: datetime.date
    ) -> None:
        """The last complete day depends on where the account reports."""
        three_am_utc = datetime.datetime(
            2026, 10, 5, 3, 0, tzinfo=datetime.timezone.utc
        )
        with mock.patch(
            f"{_MODULE}.timestamp_utils.get_current_time_utc",
            return_value=three_am_utc,
        ):
            assert ad_insights.last_complete_day(timezone_name) == expected
