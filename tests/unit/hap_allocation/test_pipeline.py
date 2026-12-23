"""Unit tests for the HAP allocation asset pipeline."""

import datetime
from unittest import mock

import pytest
import snowflake.connector
from botocore import exceptions as botocore_exceptions

import dagster as dg
from sharkninja.hap_allocation import _constants, _snowflake
from sharkninja.hap_allocation.assets import pipeline
from tests.unit import conftest
from tests.unit.hap_allocation import test_extract

_KEY = "hap/HAP_Allocation_Forecast_20261016_100000.csv"
_NEWER_KEY = "hap/HAP_Allocation_Forecast_20261016_120000.csv"
_UPLOADED_AT = datetime.datetime(2026, 10, 16, 10, 5, tzinfo=datetime.UTC)


def _uploaded_at(key: str) -> datetime.datetime:
    """A LastModified five minutes after the time in an extract name."""
    stamp = key.removesuffix(".csv")[-15:]
    return datetime.datetime.strptime(stamp, "%Y%m%d_%H%M%S").replace(
        tzinfo=datetime.UTC
    ) + datetime.timedelta(minutes=5)


def _s3_client(
    keys: list[str], uploaded: dict[str, datetime.datetime] | None = None
) -> mock.MagicMock:
    """An S3 client double that lists *keys*, each with ETag ``"<key>"``.

    LastModified comes from *uploaded*, else from the name.
    """
    uploaded = uploaded or {}
    s3_client = mock.MagicMock()
    s3_client.get_paginator.return_value.paginate.return_value = [
        {
            "Contents": [
                {
                    "Key": k,
                    "ETag": f'"{k}"',
                    "LastModified": uploaded.get(k) or _uploaded_at(k),
                }
                for k in keys
            ]
        }
    ]
    return s3_client


def _client_mock(loaded_etags: dict[str, str] | None = None) -> mock.MagicMock:
    """A Client double with the load history set."""
    hap_client = mock.create_autospec(_snowflake.Client, instance=True)
    hap_client.get_loaded_etags.return_value = loaded_etags or {}
    hap_client.stage.return_value = 2
    return hap_client


class _Run:
    """One asset run with Snowflake, S3, the clock and the database env var
    mocked.
    """

    def __init__(
        self,
        s3_client: mock.MagicMock,
        hap_client: mock.MagicMock,
        downloads: list[bytes | Exception] | None = None,
        skip_keys: list[str] | None = None,
    ) -> None:
        hap_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        s3_resource = mock.MagicMock()
        s3_resource.get_client.return_value = s3_client
        self.hap_client = hap_client
        with (
            mock.patch.object(_snowflake, "Client", return_value=hap_client),
            mock.patch.object(
                pipeline,
                "_download",
                side_effect=downloads or [test_extract.CSV] * 9,
            ) as self.download,
            mock.patch("dagster.EnvVar.get_value", return_value="test_db"),
            mock.patch.object(
                pipeline,
                "_utc_now",
                return_value=datetime.datetime(
                    2026, 10, 16, 13, tzinfo=datetime.UTC
                ),
            ),
        ):
            result = pipeline.hap_allocation_forecast_asset(
                context=dg.build_asset_context(),
                config=pipeline.LoadConfig(skip_keys=skip_keys or []),
                snowflake=hap_sf,
                new_s3_resource=s3_resource,
            )
        assert isinstance(result, dg.MaterializeResult)
        self.result = result

    def metadata(self, name: str) -> object:
        """A metadata value from the materialization."""
        assert self.result.metadata is not None
        value = self.result.metadata[name]
        assert isinstance(value, dg.MetadataValue)
        return value.value

    def check(self, name: str) -> dg.AssetCheckResult:
        """The named check result from the materialization."""
        return next(
            c for c in self.result.check_results or [] if c.check_name == name
        )


class TestListExtracts:
    """Tests for finding HAP extracts in S3."""

    def test_only_valid_names_directly_under_prefix(self) -> None:
        """Valid extract names match, oldest first; others are logged."""
        context = mock.MagicMock()
        bad_names = [
            "hap/HAP_Allocation_Forecast_20261016.csv",
            "hap/HAP_Allocation_Forecast_20261016_240000.csv",
            "hap/",
        ]
        s3_client = _s3_client(
            [_NEWER_KEY, _KEY, *bad_names],
            {name: _UPLOADED_AT for name in bad_names},
        )

        hap_extracts = (
            pipeline._list_extracts(  # pylint: disable=protected-access
                s3_client, context
            )
        )

        assert [e.key for e in hap_extracts] == [_KEY, _NEWER_KEY]
        assert context.log.warning.call_count == 2
        paginate = s3_client.get_paginator.return_value.paginate
        paginate.assert_called_once_with(
            Bucket=_constants.BUCKET, Prefix=_constants.PREFIX, Delimiter="/"
        )


class TestAsset:
    """Tests for the ETag-driven append loop."""

    def test_new_extract_is_appended(self) -> None:
        """A new file is staged and appended with its ETag."""
        run = _Run(_s3_client([_KEY]), _client_mock())

        run.hap_client.create_and_set_schema.assert_called_once()
        run.hap_client.create_tables.assert_called_once()
        run.hap_client.load_file.assert_called_once_with(_KEY, f'"{_KEY}"')
        run.hap_client.stage.assert_called_once()
        assert run.hap_client.stage.call_args.args[1] == "TEST_DB"
        run.hap_client.record_file.assert_not_called()
        assert run.metadata("staged_row_count") == 2
        assert run.metadata("file_count") == 1
        assert run.metadata("snowflake_table") == (
            "TEST_DB.HAP.HAP_ALLOCATION_FORECAST"
        )

    def test_loaded_extract_is_not_downloaded(self) -> None:
        """A file whose ETag is already recorded is skipped entirely."""
        run = _Run(_s3_client([_KEY]), _client_mock({_KEY: f'"{_KEY}"'}))

        run.download.assert_not_called()
        run.hap_client.load_file.assert_not_called()
        assert run.metadata("file_count") == 0
        assert run.metadata("skipped_count") == 1

    def test_changed_extract_is_reloaded(self) -> None:
        """A file re-sent with new contents is loaded again."""
        run = _Run(_s3_client([_KEY]), _client_mock({_KEY: '"old"'}))

        run.hap_client.load_file.assert_called_once()

    def test_extracts_load_oldest_first(self) -> None:
        """Files load in extract order, so the newest rows land last."""
        run = _Run(_s3_client([_NEWER_KEY, _KEY]), _client_mock())

        loaded = [c.args[0] for c in run.hap_client.load_file.call_args_list]
        assert loaded == [_KEY, _NEWER_KEY]

    def test_header_only_extract_is_recorded_without_staging(self) -> None:
        """An empty file is marked loaded and nothing is staged."""
        run = _Run(
            _s3_client([_KEY]),
            _client_mock(),
            downloads=[f"{test_extract.HEADER}\n".encode()],
        )

        run.hap_client.record_file.assert_called_once_with(_KEY, f'"{_KEY}"')
        run.hap_client.load_file.assert_not_called()
        run.hap_client.stage.assert_not_called()

    def test_bad_extract_does_not_block_newer_ones(self) -> None:
        """A bad file is left unrecorded, newer files still load, and the
        run then fails naming the bad file.
        """
        hap_client = _client_mock()
        with pytest.raises(RuntimeError, match=f"1 HAP extracts.*{_KEY}"):
            _Run(
                _s3_client([_KEY, _NEWER_KEY]),
                hap_client,
                downloads=[b"", test_extract.CSV],
            )

        hap_client.load_file.assert_called_once_with(
            _NEWER_KEY, f'"{_NEWER_KEY}"'
        )

    def test_file_moved_after_listing_does_not_block_newer_ones(self) -> None:
        """A file gone from S3 before its download is left for the next
        run, like any other file that did not load.
        """
        hap_client = _client_mock()
        gone = botocore_exceptions.ClientError(
            {"Error": {"Code": "NoSuchKey"}}, "GetObject"
        )
        with pytest.raises(RuntimeError, match=f"1 HAP extracts.*{_KEY}"):
            _Run(
                _s3_client([_KEY, _NEWER_KEY]),
                hap_client,
                downloads=[gone, test_extract.CSV],
            )

        hap_client.load_file.assert_called_once_with(
            _NEWER_KEY, f'"{_NEWER_KEY}"'
        )

    def test_file_replaced_during_download_is_not_loaded(self) -> None:
        """Bytes from a newer version than the listed one fail the file."""
        s3_client = mock.MagicMock()
        s3_client.head_object.return_value = {"ETag": '"new"'}
        with pytest.raises(RuntimeError, match="replaced"):
            pipeline._download(  # pylint: disable=protected-access
                s3_client, test_extract.EXTRACT
            )

    def test_skipped_key_is_recorded_without_loading(self) -> None:
        """A file named in skip_keys is marked loaded and never read, so a
        file that can never load stops failing every run.
        """
        run = _Run(
            _s3_client([_KEY, _NEWER_KEY]),
            _client_mock(),
            downloads=[test_extract.CSV],
            skip_keys=[_KEY],
        )

        run.hap_client.record_file.assert_called_once_with(_KEY, f'"{_KEY}"')
        run.hap_client.load_file.assert_called_once_with(
            _NEWER_KEY, f'"{_NEWER_KEY}"'
        )
        run.download.assert_called_once()
        assert run.metadata("file_count") == 1

    def test_skip_key_naming_no_new_extract_is_reported(self) -> None:
        """A mistyped skip key is reported instead of silently ignored."""
        context = mock.MagicMock()

        to_load = pipeline._record_skipped(  # pylint: disable=protected-access
            _client_mock(),
            [test_extract.EXTRACT],
            ["HAP_Allocation_Forecast_20261016_100000.csv"],
            context,
        )

        assert to_load == [test_extract.EXTRACT]
        assert "name no new extract" in str(context.log.warning.call_args)

    def test_name_far_after_upload_time_is_not_loaded(self) -> None:
        """A file named for a time far after its upload is rejected, so it
        cannot win the extract-time guard over real extracts.
        """
        future = "hap/HAP_Allocation_Forecast_20261210_120000.csv"
        hap_client = _client_mock()
        with pytest.raises(RuntimeError, match="the name is wrong"):
            _Run(
                _s3_client([_KEY, future], {future: _UPLOADED_AT}), hap_client
            )

        hap_client.load_file.assert_called_once_with(_KEY, f'"{_KEY}"')

    def test_late_upload_is_loaded(self) -> None:
        """A file that reaches S3 days after its extract time still loads,
        as it does after a sync outage.
        """
        run = _Run(
            _s3_client(
                [_KEY], {_KEY: _UPLOADED_AT + datetime.timedelta(days=3)}
            ),
            _client_mock(),
        )

        run.hap_client.load_file.assert_called_once_with(_KEY, f'"{_KEY}"')

    def test_snowflake_data_error_does_not_block_newer_ones(self) -> None:
        """A file Snowflake rejects is left for the next run; newer files
        still load.
        """
        hap_client = _client_mock()
        hap_client.load_file.side_effect = [
            snowflake.connector.errors.ProgrammingError("out of range"),
            None,
        ]
        with pytest.raises(RuntimeError, match=f"1 HAP extracts.*{_KEY}"):
            _Run(_s3_client([_KEY, _NEWER_KEY]), hap_client)

        assert hap_client.load_file.call_count == 2

    def test_lost_connection_ends_the_run(self) -> None:
        """A connection error is not a bad file, so the run stops at once."""
        hap_client = _client_mock()
        hap_client.load_file.side_effect = (
            snowflake.connector.errors.OperationalError("connection lost")
        )
        with pytest.raises(snowflake.connector.errors.OperationalError):
            _Run(_s3_client([_KEY, _NEWER_KEY]), hap_client)

        hap_client.load_file.assert_called_once()

    def test_missing_database_raises(self) -> None:
        """An unset SNOWFLAKE_DATABASE fails before connecting."""
        hap_sf, _conn, _cursor = conftest.build_mock_snowflake_resource()
        s3_resource = mock.MagicMock()
        s3_resource.get_client.return_value = _s3_client([_KEY])
        with (
            mock.patch("dagster.EnvVar.get_value", return_value=None),
            pytest.raises(RuntimeError, match="SNOWFLAKE_DATABASE"),
        ):
            pipeline.hap_allocation_forecast_asset(
                context=dg.build_asset_context(),
                config=pipeline.LoadConfig(),
                snowflake=hap_sf,
                new_s3_resource=s3_resource,
            )
        hap_sf.get_connection.assert_not_called()


class TestChecks:
    """Tests for the freshness check."""

    def test_failed_check_is_in_the_run_error(self) -> None:
        """A stale feed found while a file fails is named in the run error,
        as a failed run reports no checks.
        """
        old = "hap/HAP_Allocation_Forecast_20261012_100000.csv"
        bad = "hap/HAP_Allocation_Forecast_20261012_120000.csv"
        with pytest.raises(
            RuntimeError, match="Failed checks.*extracts_are_fresh"
        ):
            _Run(
                _s3_client([old, bad]),
                _client_mock(),
                downloads=[test_extract.CSV, b""],
            )

    def test_future_named_extract_does_not_make_the_feed_fresh(self) -> None:
        """A wrongly future-named file, even when skipped, is not the newest
        extract for the freshness check.
        """
        future = "hap/HAP_Allocation_Forecast_20261210_120000.csv"
        run = _Run(
            _s3_client(
                ["hap/HAP_Allocation_Forecast_20261012_010000.csv", future],
                {future: _UPLOADED_AT},
            ),
            _client_mock({"hap/earlier.csv": '"e0"'}),
            skip_keys=[future],
        )

        freshness = run.check(_constants.FRESHNESS_CHECK)
        assert not freshness.passed
        assert "2026-10-12T01:00" in str(
            freshness.metadata["newest_extract_at"]
        )

    def test_quiet_day_is_still_fresh(self) -> None:
        """HAP sends no file when nothing changed, so a day without one
        passes.
        """
        quiet = "hap/HAP_Allocation_Forecast_20261015_100000.csv"
        run = _Run(_s3_client([quiet]), _client_mock())

        assert run.check(_constants.FRESHNESS_CHECK).passed

    def test_stale_feed_warns(self) -> None:
        """No extract for over three days fails the check as a warning."""
        stale = "hap/HAP_Allocation_Forecast_20261012_100000.csv"
        run = _Run(_s3_client([stale]), _client_mock())

        freshness = run.check(_constants.FRESHNESS_CHECK)
        assert not freshness.passed
        assert freshness.severity == dg.AssetCheckSeverity.WARN

    def test_no_extracts_fails_freshness_not_the_run(self) -> None:
        """An empty prefix materializes nothing new and fails the freshness
        check, without touching Snowflake.
        """
        run = _Run(_s3_client([]), _client_mock())

        assert not run.check(_constants.FRESHNESS_CHECK).passed
        assert run.metadata("file_count") == 0
        run.hap_client.create_tables.assert_not_called()
