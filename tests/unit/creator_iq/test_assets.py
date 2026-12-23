"""Unit tests for the CreatorIQ upload and load assets."""

from typing import Any, cast
from unittest import mock

import pytest

import dagster
from sharkninja.creator_iq import _api, _constants, _snowflake
from sharkninja.creator_iq.assets import ingest, ingest_egc

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def _assets(table: _constants.Table) -> tuple[Any, Any]:
    """The upload and load assets of one table."""
    upload, load = ingest.build_table_assets(table)
    return upload, load


def _egc(table: _constants.Table) -> _constants.Table:
    """The EGC instance's version of a table."""
    return next(t for t in _constants.EGC_TABLES if t.name == table.name)


@pytest.fixture(name="s3_resource")
def _s3_resource() -> mock.MagicMock:
    """An S3 resource whose client lists one stale object."""
    resource = mock.MagicMock()
    paginator = resource.get_client.return_value.get_paginator.return_value
    paginator.paginate.return_value = [{"Contents": [{"Key": "old.json"}]}]
    return resource


@pytest.fixture(autouse=True)
def _api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sets the API keys the upload assets read."""
    monkeypatch.setenv(_constants.MAIN.api_key_env_var, "main-key")
    monkeypatch.setenv(_constants.EGC.api_key_env_var, "egc-key")


class TestS3JsonWriter:
    """Tests for the S3 file writer."""

    def test_splits_records_into_numbered_files(
        self, s3_resource: mock.MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Files hold at most RECORDS_PER_FILE records each."""
        monkeypatch.setattr(_constants, "RECORDS_PER_FILE", 2)
        writer = ingest._S3JsonWriter(s3_resource, "bucket", "p/2026-10-22")

        with mock.patch.object(ingest.utils, "upload_to_s3") as upload:
            writer.add([{"a": 1}, {"a": 2}, {"a": 3}])
            writer.close()

        keys = [str(call.args[1].path) for call in upload.call_args_list]
        assert keys == [
            "p/2026-10-22/part-00000.json",
            "p/2026-10-22/part-00001.json",
        ]
        assert (writer.record_count, writer.file_count) == (3, 2)

    def test_clear_lists_the_prefix_with_a_trailing_slash(
        self, s3_resource: mock.MagicMock
    ) -> None:
        """Without the slash one table's prefix would match another's."""
        writer = ingest._S3JsonWriter(s3_resource, "bucket", "p/2026-10-22")

        writer.clear()

        client = s3_resource.get_client.return_value
        paginate = client.get_paginator.return_value.paginate
        assert paginate.call_args.kwargs["Prefix"] == "p/2026-10-22/"
        client.delete_object.assert_called_once_with(
            Bucket="bucket", Key="old.json"
        )


class TestUploadAsset:
    """Tests for the asset that stores API records in S3."""

    def test_uploads_a_collection_with_the_fetch_time(
        self, s3_resource: mock.MagicMock
    ) -> None:
        """Records are stamped with the fetch time and counted."""
        upload_asset, _ = _assets(_constants.PAYABLES)
        records = [{"PayableID": "a"}, {"PayableID": "b"}]

        with (
            mock.patch.object(_api, "fetch_table", return_value=records),
            mock.patch.object(ingest.utils, "upload_to_s3") as upload,
        ):
            context = dagster.build_asset_context()
            result = upload_asset(context=context, new_s3_resource=s3_resource)
            run_id = context.run_id

        assert result.record_count == 2
        assert not result.incomplete_campaign_ids
        assert all(_constants.RETRIEVED_AT_KEY in r for r in records)
        assert upload.call_count == 1
        # The folder is the run date plus the run id, so runs never share one.
        assert result.folder.endswith(f"/{run_id}")

    def test_collects_incomplete_campaigns(
        self, s3_resource: mock.MagicMock
    ) -> None:
        """Short campaigns are handed to the load so it skips them."""
        upload_asset, _ = _assets(_constants.CAMPAIGN_ACTIVITY)
        results = [
            _api.CampaignResult("12", [{"Id": 1}], True),
            _api.CampaignResult("9", [], False),
            _api.CampaignResult("7", [{"Id": 2}], False),
        ]

        with (
            mock.patch.object(
                _api, "fetch_table", return_value=[{"CampaignId": 7}]
            ),
            mock.patch.object(
                _api, "fetch_per_campaign", return_value=results
            ),
            mock.patch.object(ingest.utils, "upload_to_s3"),
        ):
            result = upload_asset(
                context=dagster.build_asset_context(),
                new_s3_resource=s3_resource,
            )

        assert result.record_count == 2
        assert result.incomplete_campaign_ids == ("7", "9")

    def test_reports_the_api_requests_of_the_step(
        self, s3_resource: mock.MagicMock
    ) -> None:
        """The step's request count shows use of the 100,000 a day limit."""
        upload_asset, _ = _assets(_constants.PAYABLES)
        context = dagster.build_asset_context()

        with (
            mock.patch.object(_api, "requests_sent", side_effect=[40, 47]),
            mock.patch.object(_api, "fetch_table", return_value=[{"a": 1}]),
            mock.patch.object(ingest.utils, "upload_to_s3"),
        ):
            upload_asset(context=context, new_s3_resource=s3_resource)

        assert context.get_output_metadata("result")["api_requests"] == 7

    def test_logs_the_api_requests_of_a_failed_step(
        self, s3_resource: mock.MagicMock
    ) -> None:
        """A failed upload step uses requests too, so it still logs its count."""
        upload_asset, _ = _assets(_constants.PAYABLES)
        context = dagster.build_asset_context()

        with (
            mock.patch.object(_api, "requests_sent", side_effect=[40, 45]),
            mock.patch.object(
                _api, "fetch_table", side_effect=RuntimeError("boom")
            ),
            mock.patch.object(context.log, "info") as log_info,
            pytest.raises(RuntimeError, match="boom"),
        ):
            upload_asset(context=context, new_s3_resource=s3_resource)

        assert log_info.call_args.args[1:] == (5, "payables")

    def test_an_empty_pull_fails(self, s3_resource: mock.MagicMock) -> None:
        """No records means nothing loads and nothing is flagged deleted."""
        upload_asset, _ = _assets(_constants.BRANDS)

        with (
            mock.patch.object(_api, "fetch_table", return_value=[]),
            pytest.raises(RuntimeError, match="no brands records"),
        ):
            upload_asset(
                context=dagster.build_asset_context(),
                new_s3_resource=s3_resource,
            )

    def test_an_empty_egc_pull_fails(
        self, s3_resource: mock.MagicMock
    ) -> None:
        """EGC fails an empty pull too, so the run shows any API fault."""
        upload_asset, _ = _assets(_egc(_constants.CAMPAIGNS))

        with (
            mock.patch.object(_api, "fetch_table", return_value=[]),
            pytest.raises(RuntimeError, match="no campaigns records"),
        ):
            upload_asset(
                context=dagster.build_asset_context(),
                new_s3_resource=s3_resource,
            )

    def test_egc_reads_with_its_own_key(
        self, s3_resource: mock.MagicMock
    ) -> None:
        """Each instance is read with its own API key."""
        upload_asset, _ = _assets(_egc(_constants.TRANSACTIONS))

        with (
            mock.patch.object(
                _api, "fetch_table", return_value=[{"CiqTransactionId": 1}]
            ) as fetch,
            mock.patch.object(ingest.utils, "upload_to_s3"),
        ):
            upload_asset(
                context=dagster.build_asset_context(),
                new_s3_resource=s3_resource,
            )

        assert fetch.call_args.args[1] == "egc-key"

    def test_a_missing_api_key_fails(
        self, s3_resource: mock.MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The run stops before any request when the key is not set."""
        monkeypatch.delenv(_constants.MAIN.api_key_env_var)
        upload_asset, _ = _assets(_constants.BRANDS)

        with pytest.raises(RuntimeError, match="is not set"):
            upload_asset(
                context=dagster.build_asset_context(),
                new_s3_resource=s3_resource,
            )


class _FakeClient:
    """Stands in for the Snowflake client and records what it was asked."""

    def __init__(self, copied_rows: int, keyless: int = 0) -> None:
        self.copied_rows = copied_rows
        self.keyless = keyless
        self.incomplete: list[str] | None = None

    def create_table(self, table: _constants.Table) -> None:
        """Does nothing."""

    def create_stage_from_env_vars(self, s3_prefix: str, stage: str) -> None:
        """Does nothing."""

    def copy_into_batch(
        self, _table: _constants.Table, _folder: str
    ) -> _snowflake.BatchCounts:
        """Reports the configured number of copied rows."""
        return _snowflake.BatchCounts(
            rows=self.copied_rows, keys=1, keyless=self.keyless
        )

    def merge_and_flag_deleted(
        self, _table: _constants.Table, incomplete_campaign_ids: list[str]
    ) -> _snowflake.MergeCounts:
        """Records the incomplete campaigns and reports fixed counts."""
        self.incomplete = incomplete_campaign_ids
        return _snowflake.MergeCounts(inserted=1, updated=0, flagged_deleted=0)


class TestLoadAsset:
    """Tests for the asset that merges S3 records into Snowflake."""

    def _run(self, client: _FakeClient, upload: ingest.Upload) -> None:
        """Runs the activity load asset against the fake client."""
        _, load_asset = _assets(_constants.CAMPAIGN_ACTIVITY)
        snowflake = mock.MagicMock()
        with mock.patch.object(_snowflake, "Client", return_value=client):
            load_asset(
                context=dagster.build_asset_context(),
                upload=upload,
                snowflake=cast(Any, snowflake),
            )

    def test_passes_incomplete_campaigns_to_the_merge(self) -> None:
        """Short campaigns are kept out of the deleted flagging."""
        client = _FakeClient(copied_rows=2)

        self._run(client, ingest.Upload("2026-10-22", 2, ("7",)))

        assert client.incomplete == ["7"]

    def test_a_copy_count_mismatch_fails(self) -> None:
        """A different count means the folder no longer holds this run."""
        client = _FakeClient(copied_rows=3)

        with pytest.raises(RuntimeError, match="expected 2"):
            self._run(client, ingest.Upload("2026-10-22", 2, ()))
        assert client.incomplete is None

    def test_a_keyless_record_stops_before_the_merge(self) -> None:
        """One keyless record would get its real row flagged deleted."""
        client = _FakeClient(copied_rows=2, keyless=1)

        with pytest.raises(RuntimeError, match="1 copied .* have no key"):
            self._run(client, ingest.Upload("2026-10-22", 2, ()))
        assert client.incomplete is None


def test_every_table_has_an_upload_and_a_load_asset() -> None:
    """Two assets per table, named after the table."""
    names = {a.key.to_user_string() for a in ingest.all_assets}

    assert len(ingest.all_assets) == 2 * len(_constants.TABLES)
    for table in _constants.TABLES:
        assert set(table.asset_names) <= names


def test_egc_assets_are_separate_from_the_main_assets() -> None:
    """EGC assets have their own names, so the two instances never mix."""
    main = {a.key.to_user_string() for a in ingest.all_assets}
    egc = {a.key.to_user_string() for a in ingest_egc.all_assets}

    assert len(egc) == 2 * len(_constants.EGC_TABLES)
    assert not main & egc
    assert all(name.startswith("creator_iq_egc_") for name in egc)
