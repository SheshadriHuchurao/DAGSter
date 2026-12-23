"""Tests the two assets that every feed's deliveries pass through."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import pathlib
from collections.abc import Callable
from typing import Any, Final, NamedTuple, Optional, cast
from unittest import mock

import pytest
import requests
from snowflake.connector import errors as snowflake_errors

import dagster
from sharkninja.common import constants
from sharkninja.seko import _constants as seko_constants
from sharkninja.vendor_email import (
    _constants,
    _feeds,
    _graph,
    _loading,
    _manifest,
    _storage,
    catalog,
)
from sharkninja.vendor_email.assets import _factory
from tests.unit.vendor_email import _helpers, _manifest_db, _parsing_helpers

_FEED: Final = _helpers.feed(
    file_format="csv",
    attachment_globs=("pick slip_*.csv",),
    columns=(
        _feeds.Column("pick_slip", name="pickslip"),
        _feeds.Column("units", "NUMBER(38,0)"),
    ),
)
_DELIVERY: Final = _helpers.delivery(attachment_name="Pick Slip_1.csv")


class _Stored(NamedTuple):
    """What S3, the manifest and Dagster hold before a table run."""

    # Day records that could not be read, by key.
    unreadable: tuple[str, ...] = ()
    # A manifest run by the real scripts, else a mock.
    manifest: Optional[_manifest_db.Client] = None
    # The freshness stamp of the latest materialization, if any.
    stamp: Optional[float] = None


def _loaded(*deliveries: _storage.Delivery) -> _manifest_db.Client:
    """A manifest showing these deliveries LOADED by an earlier run."""
    manifest = _manifest_db.Client()
    _manifest.ensure(manifest)
    for delivery in deliveries:
        _manifest.record(
            manifest,
            _manifest.Entry(
                delivery,
                _manifest.Status.LOADED,
                "run-0",
                rows_loaded=5,
                rows_deleted=2,
            ),
        )
    return manifest


def _status(manifest: _manifest_db.Client, key: str) -> tuple[Any, ...]:
    """A delivery's status, run and counts in the manifest."""
    row = manifest.row(key)
    return (
        row["status"],
        row["dagster_run_id"],
        row["rows_loaded"],
        row["rows_deleted"],
    )


def _assets() -> dict[str, dagster.AssetsDefinition]:
    """The feed's assets by name."""
    return {
        asset.key.to_user_string(): asset
        for asset in _factory.build_feed_assets(_FEED)
    }


def _body(asset: dagster.AssetsDefinition) -> Callable[..., Any]:
    """An asset's function, unwrapped so mocks stand in for resources."""
    return cast(
        Callable[..., Any], cast(Any, asset.op.compute_fn).decorated_fn
    )


def _context(tags: dict[str, str]) -> mock.MagicMock:
    """A run of the 2026-10-07 partition carrying these tags."""
    context = mock.MagicMock()
    context.run.tags = tags
    context.partition_key = "2026-10-07"
    context.run_id = "run-1"
    context.retry_number = 0
    context.asset_key = dagster.AssetKey("acme_pickslip_table")
    return context


def _reader() -> tuple[_graph.MailReader, mock.MagicMock]:
    """A real mail reader, and the HTTP session standing in for Graph."""
    reader = _graph.MailReader(
        mailbox="vendors@sharkninja.com",
        tenant_id="tenant",
        client_id="client",
        client_secret="secret",
    )
    reader._session = session = mock.MagicMock()
    session.headers = {}
    return reader, session


class TestShape:
    """Tests names, pools, partitions and dependencies."""

    def test_two_assets_named_for_the_feed(self) -> None:
        """Two steps, because the S3 object is the hand-off."""
        assets = _assets()
        raw = assets["acme_pickslip_raw_in_s3"]
        table = assets["acme_pickslip_table"]
        assert set(assets) == {
            "acme_pickslip_raw_in_s3",
            "acme_pickslip_table",
        }
        assert raw.op.pool == _constants.GRAPH_POOL
        assert table.op.pool == "vendor_email_acme_pickslip"
        assert raw.op.retry_policy == _constants.FETCH_RETRY_POLICY
        assert table.op.retry_policy == _constants.LOAD_RETRY_POLICY
        assert raw.partitions_def == _constants.PARTITIONS
        assert {
            dep.asset_key for spec in table.specs for dep in spec.deps
        } == {raw.key}
        assert [spec.name for spec in table.check_specs] == [
            _factory.COLUMNS_CHECK,
            _factory.READABLE_CHECK,
            _factory.ROWS_CHECK,
            _factory.XLS_LIMIT_CHECK,
        ]

    def test_every_catalog_description_fits_150_characters(self) -> None:
        """The asset and check descriptions keep to the prose limit."""
        for feed in catalog.FEEDS:
            for asset in _factory.build_feed_assets(feed):
                texts = [spec.description for spec in asset.specs]
                texts += [spec.description for spec in asset.check_specs]
                assert max(len(text or "") for text in texts) <= 150


class TestRaw:
    """Tests fetching a delivery's bytes to S3."""

    def test_a_replay_fetches_nothing(self) -> None:
        """Without delivery tags the day is replayed from S3."""
        reader = mock.MagicMock()
        result = _body(_assets()["acme_pickslip_raw_in_s3"])(
            _context({}), reader, mock.MagicMock(), mock.MagicMock()
        )
        reader.download_attachment.assert_not_called()
        assert result.metadata["mode"] == "replay"

    def test_lands_bytes_then_record_and_marks_the_manifest(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The record is written after the bytes, so a replay never
        finds a record whose attachment is missing."""
        payload = tmp_path / "Pick Slip_1.csv"
        payload.write_bytes(b"Pick Slip,Units\nA,1\n")
        reader = mock.MagicMock()
        reader.download_attachment.return_value = payload
        reader.attachment_size.return_value = payload.stat().st_size + 500
        s3_resource = mock.MagicMock()
        with (
            # The stand-in keeps the bucket every object is named by.
            mock.patch.object(
                _factory._snowflake, "Client", bucket=constants.NEW_AWS_BUCKET
            ),
            mock.patch.object(_factory._manifest, "ensure"),
            mock.patch.object(_factory._manifest, "record") as record,
        ):
            result = _body(_assets()["acme_pickslip_raw_in_s3"])(
                _context(_DELIVERY.to_tags()),
                reader,
                s3_resource,
                mock.MagicMock(),
            )
        uploads = (
            s3_resource.get_client.return_value.upload_file.call_args_list
        )
        assert [call.args[1] for call in uploads] == [
            constants.NEW_AWS_BUCKET
        ] * 2
        assert uploads[1].args[2].endswith(_storage.SIDECAR_NAME)
        entry = record.call_args.args[1]
        assert entry.status == _manifest.Status.LANDED
        assert len(entry.delivery.content_sha256) == 64
        assert result.metadata["size_bytes"] == payload.stat().st_size

    def test_a_cut_off_download_is_retried(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Graph's stream can end early with no error; the size it
        reports shows the file is short, so the fetch tries again."""
        payload = tmp_path / "Pick Slip_1.xls"
        payload.write_bytes(b"x" * 18_000)
        reader = mock.MagicMock()
        reader.download_attachment.return_value = payload
        reader.attachment_size.return_value = 27_000
        s3_resource = mock.MagicMock()
        with pytest.raises(OSError, match="cut off"):
            _factory.land(
                reader,
                s3_resource,
                _FEED.raw_data_set_def,
                _DELIVERY,
                mock.MagicMock(),
            )
        s3_resource.get_client.assert_not_called()

    def test_an_oversize_attachment_is_not_retried(self) -> None:
        """Every retry would stream the same oversize file again."""
        reader = mock.MagicMock()
        reader.download_attachment.side_effect = dagster.Failure("too big")
        with pytest.raises(dagster.Failure, match="too big") as raised:
            _factory.land(
                reader,
                mock.MagicMock(),
                _FEED.raw_data_set_def,
                _DELIVERY,
                mock.MagicMock(),
            )
        assert not raised.value.allow_retries

    @pytest.mark.parametrize("status", [404, 405])
    def test_an_attachment_graph_cannot_serve_is_not_retried(
        self, status: int
    ) -> None:
        """A 404 or 405 from `$value` is permanent: the attachment is
        gone, or has no bytes to serve, however often it is asked."""
        reader = mock.MagicMock()
        reader.download_attachment.side_effect = requests.HTTPError(
            response=mock.MagicMock(status_code=status)
        )
        with pytest.raises(dagster.Failure, match=str(status)) as raised:
            _factory.land(
                reader,
                mock.MagicMock(),
                _FEED.raw_data_set_def,
                _DELIVERY,
                mock.MagicMock(),
            )
        assert not raised.value.allow_retries

    def test_a_transient_fetch_error_is_still_retried(self) -> None:
        """Throttling that outlasted the client's own retries."""
        reader = mock.MagicMock()
        reader.download_attachment.side_effect = requests.HTTPError(
            response=mock.MagicMock(status_code=503)
        )
        with pytest.raises(requests.HTTPError):
            _factory.land(
                reader,
                mock.MagicMock(),
                _FEED.raw_data_set_def,
                _DELIVERY,
                mock.MagicMock(),
            )

    def test_a_token_the_login_endpoint_will_not_renew_is_retried(
        self,
    ) -> None:
        """A 503 while renewing the token is not the attachment's fault.
        It is not refused or recorded FAILED, so the step retries it."""
        reader, session = _reader()
        session.get.return_value = mock.MagicMock(status_code=401)
        with (
            mock.patch.object(
                requests,
                "post",
                return_value=mock.MagicMock(status_code=503, ok=False),
            ),
            mock.patch.object(_factory._manifest, "record_alone") as record,
            pytest.raises(Exception) as raised,
        ):
            _body(_assets()["acme_pickslip_raw_in_s3"])(
                _context(_DELIVERY.to_tags()),
                reader,
                mock.MagicMock(),
                mock.MagicMock(),
            )
        assert "503" in str(raised.value)
        assert getattr(raised.value, "allow_retries", True)
        record.assert_not_called()

    def test_a_transient_fault_on_the_last_retry_is_recorded(self) -> None:
        """Once no retry is left the delivery is recorded FAILED, so it
        does not vanish from the manifest."""
        reader = mock.MagicMock()
        reader.download_attachment.side_effect = requests.HTTPError(
            "503 Service Unavailable", response=mock.MagicMock(status_code=503)
        )
        context = _context(_DELIVERY.to_tags())
        context.retry_number = _constants.FETCH_RETRY_POLICY.max_retries
        with (
            mock.patch.object(_factory._manifest, "record_alone") as record,
            pytest.raises(requests.HTTPError),
        ):
            _body(_assets()["acme_pickslip_raw_in_s3"])(
                context, reader, mock.MagicMock(), mock.MagicMock()
            )
        entry = record.call_args.args[3]
        assert (entry.status, entry.reason) == (
            _manifest.Status.FAILED,
            "503 Service Unavailable",
        )

    def test_a_manifest_fault_does_not_hide_the_fetch_error(self) -> None:
        """The fetch's own error is raised when recording it also fails."""
        reader = mock.MagicMock()
        reader.download_attachment.side_effect = requests.HTTPError(
            "503 Service Unavailable", response=mock.MagicMock(status_code=503)
        )
        context = _context(_DELIVERY.to_tags())
        context.retry_number = _constants.FETCH_RETRY_POLICY.max_retries
        with (
            mock.patch.object(
                _factory._manifest,
                "record_alone",
                side_effect=snowflake_errors.ProgrammingError("down"),
            ),
            pytest.raises(requests.HTTPError, match="503"),
        ):
            _body(_assets()["acme_pickslip_raw_in_s3"])(
                context, reader, mock.MagicMock(), mock.MagicMock()
            )

    def test_an_oversize_download_is_refused_for_good(self) -> None:
        """The client's own size cap is the content's fault."""
        reader, session = _reader()
        response = session.get.return_value
        response.status_code = 200
        response.__enter__.return_value = response
        response.iter_content.return_value = [b"x" * 8, b"x" * 8]
        with (
            mock.patch.object(seko_constants, "MAX_ATTACHMENT_BYTES", 10),
            pytest.raises(dagster.Failure, match="larger than") as raised,
        ):
            _factory.land(
                reader,
                mock.MagicMock(),
                _FEED.raw_data_set_def,
                _DELIVERY,
                mock.MagicMock(),
            )
        assert not raised.value.allow_retries

    def test_a_refused_fetch_is_recorded_failed_with_its_reason(self) -> None:
        """Without a manifest row the delivery would vanish from view."""
        reader = mock.MagicMock()
        reader.download_attachment.side_effect = requests.HTTPError(
            response=mock.MagicMock(status_code=405)
        )
        with (
            mock.patch.object(_factory._snowflake, "Client"),
            mock.patch.object(_factory._manifest, "ensure"),
            mock.patch.object(_factory._manifest, "record") as record,
            pytest.raises(dagster.Failure, match="405"),
        ):
            _body(_assets()["acme_pickslip_raw_in_s3"])(
                _context(_DELIVERY.to_tags()),
                reader,
                mock.MagicMock(),
                mock.MagicMock(),
            )
        entry = record.call_args.args[1]
        assert (entry.delivery, entry.status) == (
            _DELIVERY,
            _manifest.Status.FAILED,
        )
        assert "405" in entry.reason

    def test_a_delivery_from_another_day_fails(self) -> None:
        """The partition is the received date, never the run date."""
        tags = _helpers.delivery(
            received_at=_helpers.RECEIVED_AT.replace(day=8)
        ).to_tags()
        with pytest.raises(dagster.Failure, match="partition"):
            _body(_assets()["acme_pickslip_raw_in_s3"])(
                _context(tags),
                mock.MagicMock(),
                mock.MagicMock(),
                mock.MagicMock(),
            )


class TestTable:
    """Tests parsing from S3 and replacing by scope."""

    @staticmethod
    def _run(
        tags: dict[str, str],
        deliveries: list[_storage.Delivery],
        load_error: Exception | None = None,
        content: bytes | dict[str, bytes] = b"Pick Slip,Units,Extra\nA,1,x\n",
        stored: _Stored = _Stored(),
    ) -> tuple[Any, mock.MagicMock]:
        """One table run against stand-ins: the result and the load mock.
        Each test patches `_manifest.record_all` itself."""

        def download(
            _s3: object, object_def: Any, destination: pathlib.Path
        ) -> pathlib.Path:
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(
                content
                if isinstance(content, bytes)
                else next(
                    body
                    for key, body in content.items()
                    if f"/{key}/" in str(object_def.path)
                )
            )
            return destination

        context = _context(tags)
        if stored.stamp is not None:
            latest = context.instance.get_latest_materialization_event
            latest.return_value.asset_materialization.metadata = {
                _factory.LAST_UPDATED: dagster.MetadataValue.timestamp(
                    stored.stamp
                )
            }
        with (
            mock.patch.object(
                _factory._storage,
                "read_sidecar",
                return_value=deliveries[0] if deliveries else None,
            ),
            mock.patch.object(
                _factory._storage,
                "day_deliveries",
                return_value=_storage.DayListing(
                    deliveries, stored.unreadable
                ),
            ),
            mock.patch.object(
                _factory._storage, "download", side_effect=download
            ),
            mock.patch.object(
                _factory._snowflake,
                "Client",
                return_value=stored.manifest or mock.MagicMock(),
            ),
            mock.patch.object(_factory._manifest, "ensure") as ensure,
            mock.patch.object(
                _factory._loading,
                "load",
                side_effect=load_error,
                return_value=dagster.MaterializeResult(
                    metadata={"rows_loaded": 1, "rows_deleted": 3}
                ),
            ) as load,
        ):
            result = _body(_assets()["acme_pickslip_table"])(
                context, mock.MagicMock(), mock.MagicMock()
            )
        ensure.assert_called_once()
        return result, load

    def test_a_delivery_run_replaces_only_its_delivery(self) -> None:
        """Scope is the delivery key: O(1) per delivery, and concurrent
        runs on one day never touch each other's rows."""
        with mock.patch.object(_factory._manifest, "record_all") as record_all:
            result, load = self._run(_DELIVERY.to_tags(), [_DELIVERY])
        assert load.call_args.args[2] == _loading.delivery_scope(_DELIVERY)
        assert load.call_args.args[4] == 1
        assert record_all.call_args.args[2] == _manifest.Status.LOADED
        assert record_all.call_args.args[4] == _manifest.RowCounts(
            {_DELIVERY.key: 1}, {_DELIVERY.key: 3}
        )
        stamp = result.metadata["dagster/last_updated_timestamp"]
        assert stamp.value == _DELIVERY.received_at.timestamp()
        check, readable, rows, _ = result.check_results
        assert readable.passed and rows.passed
        assert result.metadata["skipped_rows"] == 0
        assert (check.check_name, check.passed) == (
            _factory.COLUMNS_CHECK,
            False,
        )
        assert check.metadata["undeclared_columns"].data == ["extra"]

    def test_a_late_replay_of_old_mail_never_moves_freshness_back(
        self,
    ) -> None:
        """The freshness check reads the latest materialization of any
        day, so a catch-up or replay of old mail keeps the newer stamp
        the table already carries."""
        newer = _DELIVERY.received_at.timestamp() + 86_400
        with mock.patch.object(_factory._manifest, "record_all"):
            result, _ = self._run(
                _DELIVERY.to_tags(), [_DELIVERY], stored=_Stored(stamp=newer)
            )
        stamp = result.metadata["dagster/last_updated_timestamp"]
        assert stamp.value == newer

    def test_newer_mail_moves_freshness_forward(self) -> None:
        """The usual case: the delivery is the newest mail loaded."""
        older = _DELIVERY.received_at.timestamp() - 86_400
        with mock.patch.object(_factory._manifest, "record_all"):
            result, _ = self._run(
                _DELIVERY.to_tags(), [_DELIVERY], stored=_Stored(stamp=older)
            )
        stamp = result.metadata["dagster/last_updated_timestamp"]
        assert stamp.value == _DELIVERY.received_at.timestamp()

    def test_a_run_without_tags_replays_the_whole_day(self) -> None:
        """Every delivery landed that day reloads from S3."""
        second = _helpers.delivery(message_id="msg-2", key="k2")
        with mock.patch.object(_factory._manifest, "record_all") as record_all:
            _, load = self._run({}, [_DELIVERY, second])
        assert load.call_args.args[2] == _loading.day_scope(
            _FEED, "2026-10-07", [_DELIVERY.key, "k2"]
        )
        assert len(load.call_args.args[3]) == 2
        assert record_all.call_args.args[1] == [_DELIVERY, second]
        assert record_all.call_args.args[4] == _manifest.RowCounts(
            {_DELIVERY.key: 1, "k2": 1}
        )

    def test_replaying_an_empty_day_fails_without_deleting(self) -> None:
        """An empty replay would only delete the day's rows."""
        with (
            mock.patch.object(_factory._manifest, "record_all"),
            pytest.raises(dagster.Failure, match="Nothing"),
        ):
            self._run({}, [])

    def test_a_failed_load_is_recorded_and_raised(self) -> None:
        """The manifest keeps a FAILED delivery's mail out of cleanup, and
        names the error."""
        with (
            mock.patch.object(_factory._manifest, "record") as record,
            pytest.raises(RuntimeError, match="boom"),
        ):
            self._run(
                _DELIVERY.to_tags(),
                [_DELIVERY],
                load_error=RuntimeError("boom"),
            )
        entry = record.call_args.args[1]
        assert (entry.status, entry.reason) == (
            _manifest.Status.FAILED,
            "boom",
        )

    def test_a_missing_required_header_fails_and_is_recorded(self) -> None:
        """The delivery is FAILED with the reason, never LOADED, so
        cleanup keeps its mail and nothing loads as all-NULL."""
        with (
            mock.patch.object(_factory._manifest, "record_all"),
            mock.patch.object(_factory._manifest, "record") as record,
            pytest.raises(dagster.Failure, match="units") as raised,
        ):
            self._run(
                _DELIVERY.to_tags(), [_DELIVERY], content=b"Pick Slip\nA\n"
            )
        assert not raised.value.allow_retries
        entry = record.call_args.args[1]
        assert (entry.delivery, entry.status) == (
            _DELIVERY,
            _manifest.Status.FAILED,
        )
        assert "units" in entry.reason

    def test_a_failed_day_load_leaves_loaded_deliveries_loaded(self) -> None:
        """The transaction rolled back, so rows loaded before are still
        there; only deliveries never loaded are marked FAILED."""
        second = _helpers.delivery(message_id="msg-2", key="k2")
        manifest = _loaded(_DELIVERY)
        with pytest.raises(RuntimeError, match="boom"):
            self._run(
                {},
                [_DELIVERY, second],
                load_error=RuntimeError("boom"),
                stored=_Stored(manifest=manifest),
            )
        assert _status(manifest, _DELIVERY.key) == ("LOADED", "run-0", 5, 2)
        assert _status(manifest, "k2")[0] == "FAILED"
        assert manifest.row("k2")["status_reason"] == "boom"

    def test_a_staging_fault_leaves_loaded_deliveries_loaded(self) -> None:
        """An S3 fault before the load changed nothing, so a delivery
        already LOADED keeps that status."""
        manifest = _loaded(_DELIVERY)
        with (
            mock.patch.object(
                _factory, "_stage_delivery", side_effect=OSError("s3 down")
            ),
            pytest.raises(OSError, match="s3 down"),
        ):
            self._run(
                _DELIVERY.to_tags(),
                [_DELIVERY],
                stored=_Stored(manifest=manifest),
            )
        assert _status(manifest, _DELIVERY.key) == ("LOADED", "run-0", 5, 2)

    def test_a_rejected_delivery_does_not_block_its_day(self) -> None:
        """The rest of the day loads, and the rejected delivery is FAILED
        with its reason. The run then fails, so the rejection is seen."""
        bad = _helpers.delivery(message_id="msg-2", key="k2")
        context = _context({})
        with (
            mock.patch(f"{__name__}._context", return_value=context),
            mock.patch.object(_factory._manifest, "record_all") as record_all,
            mock.patch.object(_factory._manifest, "record") as record,
            pytest.raises(dagster.Failure, match="k2") as raised,
        ):
            self._run(
                {},
                [_DELIVERY, bad],
                content={
                    _DELIVERY.key: b"Pick Slip,Units\nA,1\n",
                    "k2": b"Pick Slip\nA\n",
                },
            )
        assert not raised.value.allow_retries
        (call,) = record_all.call_args_list
        assert (call.args[1], call.args[2]) == (
            [_DELIVERY],
            _manifest.Status.LOADED,
        )
        entry = record.call_args.args[1]
        assert (entry.delivery, entry.status) == (bad, _manifest.Status.FAILED)
        assert "units" in entry.reason
        (event,) = context.log_event.call_args.args
        assert isinstance(event, dagster.AssetMaterialization)
        assert (event.partition, event.metadata["deliveries"].value) == (
            "2026-10-07",
            1,
        )

    def test_the_rows_of_a_rejected_delivery_are_outside_the_scope(
        self,
    ) -> None:
        """A day replay replaces every other row of the day once."""
        bad = _helpers.delivery(message_id="msg-2", key="k2")
        with (
            mock.patch.object(_factory._manifest, "record_all"),
            mock.patch.object(_factory._manifest, "record"),
            mock.patch.object(_factory, "_reject_skipped") as reject,
        ):
            _, load = self._run(
                {},
                [_DELIVERY, bad],
                content={
                    _DELIVERY.key: b"Pick Slip,Units\nA,1\n",
                    "k2": b"Pick Slip\nA\n",
                },
            )
        assert load.call_args.args[2] == _loading.day_scope(
            _FEED, "2026-10-07", [_DELIVERY.key]
        )
        assert len(load.call_args.args[3]) == 1
        reject.assert_called_once()

    def test_unreadable_bytes_fail_the_delivery_for_good(self) -> None:
        """A file that no reader can read is FAILED with the reason and
        is not retried, as any content fault is."""
        unbalanced = b'Pick Slip,Units\n"A,1\n'
        with (
            mock.patch.object(_factory._manifest, "record_all") as record_all,
            mock.patch.object(_factory._manifest, "record") as record,
            pytest.raises(dagster.Failure, match="Could not read") as raised,
        ):
            self._run(_DELIVERY.to_tags(), [_DELIVERY], content=unbalanced)
        assert not raised.value.allow_retries
        record_all.assert_not_called()
        entry = record.call_args.args[1]
        assert (entry.delivery, entry.status) == (
            _DELIVERY,
            _manifest.Status.FAILED,
        )
        # The delivered name, never the scratch file it was read from.
        assert f"Could not read {_DELIVERY.file_name!r}" in entry.reason

    def test_unreadable_bytes_do_not_block_their_day(self) -> None:
        """A day replay skips just the unreadable delivery."""
        bad = _helpers.delivery(message_id="msg-2", key="k2")
        with (
            mock.patch.object(_factory._manifest, "record_all") as record_all,
            mock.patch.object(_factory._manifest, "record") as record,
            pytest.raises(dagster.Failure, match="k2") as raised,
        ):
            self._run(
                {},
                [_DELIVERY, bad],
                content={
                    _DELIVERY.key: b"Pick Slip,Units\nA,1\n",
                    "k2": b'Pick Slip,Units\n"A,1\n',
                },
            )
        assert not raised.value.allow_retries
        (call,) = record_all.call_args_list
        assert (call.args[1], call.args[2]) == (
            [_DELIVERY],
            _manifest.Status.LOADED,
        )
        entry = record.call_args.args[1]
        assert (entry.delivery, entry.status) == (bad, _manifest.Status.FAILED)

    def test_a_rejected_delivery_already_loaded_keeps_loaded(self) -> None:
        """Its earlier rows are still in the table, so it stays LOADED.
        It is named at WARNING, and the run still fails."""
        bad = _helpers.delivery(message_id="msg-2", key="k2")
        context = _context({})
        manifest = _loaded(bad)
        with (
            mock.patch(f"{__name__}._context", return_value=context),
            pytest.raises(dagster.Failure, match="k2"),
        ):
            self._run(
                {},
                [_DELIVERY, bad],
                content={
                    _DELIVERY.key: b"Pick Slip,Units\nA,1\n",
                    "k2": b"Pick Slip\nA\n",
                },
                stored=_Stored(manifest=manifest),
            )
        assert _status(manifest, "k2") == ("LOADED", "run-0", 5, 2)
        assert _status(manifest, _DELIVERY.key)[:3] == ("LOADED", "run-1", 1)
        warning = context.log.warning.call_args
        assert "k2" in warning.args[0] % warning.args[1:]

    def test_a_rejected_rerun_of_a_loaded_delivery_keeps_loaded(
        self,
    ) -> None:
        """A tagged rerun refused before its load deleted nothing."""
        context = _context(_DELIVERY.to_tags())
        manifest = _loaded(_DELIVERY)
        with (
            mock.patch(f"{__name__}._context", return_value=context),
            pytest.raises(dagster.Failure, match="units") as raised,
        ):
            self._run(
                _DELIVERY.to_tags(),
                [_DELIVERY],
                content=b"Pick Slip\nA\n",
                stored=_Stored(manifest=manifest),
            )
        assert not raised.value.allow_retries
        assert _status(manifest, _DELIVERY.key) == ("LOADED", "run-0", 5, 2)
        context.log.warning.assert_called_once()

    def test_an_unreadable_record_is_kept_and_named(self) -> None:
        """A corrupt delivery.json cannot block its day; its rows stay."""
        with (
            mock.patch.object(_factory._manifest, "record_all") as record_all,
            pytest.raises(dagster.Failure, match="k9") as raised,
        ):
            self._run({}, [_DELIVERY], stored=_Stored(unreadable=("k9",)))
        assert not raised.value.allow_retries
        assert record_all.call_args.args[2] == _manifest.Status.LOADED

    def test_a_day_with_every_delivery_rejected_changes_nothing(self) -> None:
        """Replacing with nothing would only delete the day's rows."""
        with (
            mock.patch.object(_factory._manifest, "record_all") as record_all,
            mock.patch.object(_factory._manifest, "record"),
            pytest.raises(dagster.Failure, match="nothing was changed"),
        ):
            self._run({}, [_DELIVERY], content=b"Pick Slip\nA\n")
        record_all.assert_not_called()

    def test_a_row_longer_than_its_header_is_skipped_and_warned(
        self,
    ) -> None:
        """A shifted row is never loaded, and never silently dropped."""
        with mock.patch.object(_factory._manifest, "record_all"):
            result, _ = self._run(
                _DELIVERY.to_tags(),
                [_DELIVERY],
                content=b"Pick Slip,Units,Extra\nA,1,x\nB,2,x,y\n",
            )
        assert result.metadata["skipped_rows"] == 1
        rows = result.check_results[2]
        assert (rows.check_name, rows.passed, rows.severity) == (
            _factory.ROWS_CHECK,
            False,
            dagster.AssetCheckSeverity.WARN,
        )
        assert rows.metadata["skipped_rows"].value == 1

    def test_a_missing_optional_header_passes_and_is_named(self) -> None:
        """An optional column is one a file may leave out, such as a
        retired legacy column, so its absence is recorded, not warned."""
        staged = _factory.Staged([], {}, (), ("city",), {})
        result = _factory.columns_check(staged)
        assert result.passed
        absent = cast(
            dagster.JsonMetadataValue, result.metadata["declared_but_absent"]
        )
        assert absent.data == ["city"]

    def test_an_undeclared_header_still_warns_beside_an_absent_one(
        self,
    ) -> None:
        """A header no column takes is data that is not loaded."""
        staged = _factory.Staged([], {}, ("notes",), ("city",), {})
        result = _factory.columns_check(staged)
        assert (result.passed, result.severity) == (
            False,
            dagster.AssetCheckSeverity.WARN,
        )
        assert "notes" in (result.description or "")
        assert "city" not in (result.description or "")


class TestTableOutcomes:
    """Tests what a table run records when it loads no rows, or when
    recording its failure fails too."""

    def test_a_delivery_of_zero_rows_does_not_move_freshness(self) -> None:
        """A header-only report is not mail with data in it, so the feed
        is as stale as before it came."""
        older = _DELIVERY.received_at.timestamp() - 86_400
        with mock.patch.object(_factory._manifest, "record_all"):
            result, _ = TestTable._run(
                _DELIVERY.to_tags(),
                [_DELIVERY],
                content=b"Pick Slip,Units\n",
                stored=_Stored(stamp=older),
            )
        stamp = result.metadata["dagster/last_updated_timestamp"]
        assert stamp.value == older

    def test_a_fault_recording_a_failed_load_keeps_the_loads_error(
        self,
    ) -> None:
        """The load's error may have broken the connection; the run must
        still fail with that error, not the manifest's."""
        context = _context(_DELIVERY.to_tags())
        with (
            mock.patch(f"{__name__}._context", return_value=context),
            mock.patch.object(
                _factory._manifest,
                "record",
                side_effect=snowflake_errors.OperationalError("closed"),
            ),
            pytest.raises(RuntimeError, match="boom"),
        ):
            TestTable._run(
                _DELIVERY.to_tags(),
                [_DELIVERY],
                load_error=RuntimeError("boom"),
            )
        context.log.exception.assert_called_once()


class TestDamagedWorkbook:
    """Tests a workbook damaged inside an intact zip in a day replay."""

    def test_a_truncated_sheet_does_not_block_its_day(self) -> None:
        """A workbook whose sheet XML is cut short is refused as content,
        so a day replay skips just that delivery."""
        bad = _helpers.delivery(message_id="msg-2", key="k2")
        workbook_feed = _FEED._replace(
            file_format="xlsx", attachment_globs=("pick slip_*.xlsx",)
        )
        with (
            mock.patch(f"{__name__}._FEED", workbook_feed),
            mock.patch.object(_factory._manifest, "record_all") as record_all,
            mock.patch.object(_factory._manifest, "record") as record,
            pytest.raises(dagster.Failure, match="k2") as raised,
        ):
            TestTable._run(
                {},
                [_DELIVERY, bad],
                content={
                    _DELIVERY.key: _parsing_helpers.workbook_bytes(
                        [["Pick Slip", "Units"], ["A", 1]]
                    ),
                    "k2": _parsing_helpers.truncated_sheet_xlsx(),
                },
            )
        assert not raised.value.allow_retries
        (call,) = record_all.call_args_list
        assert call.args[1] == [_DELIVERY]
        entry = record.call_args.args[1]
        assert (entry.delivery, entry.status) == (bad, _manifest.Status.FAILED)
        assert "Could not read" in entry.reason


class TestRerunOfALoadedDelivery:
    """Tests a LOADED delivery's raw step run again, against the real
    manifest scripts."""

    def test_a_refused_rerun_leaves_it_loaded_and_movable(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A refused re-run leaves the earlier rows in the table. The row
        stays LOADED with that load's counts, so the mail can move."""
        manifest = _manifest_db.Client()
        _manifest.ensure(manifest)
        _manifest.record(
            manifest,
            _manifest.Entry(
                _DELIVERY,
                _manifest.Status.LOADED,
                "run-0",
                rows_loaded=5,
                rows_deleted=2,
            ),
        )
        payload = tmp_path / "Pick Slip_1.csv"
        payload.write_bytes(b"Pick Slip\nA\n")
        reader = mock.MagicMock()
        reader.download_attachment.return_value = payload
        reader.attachment_size.return_value = payload.stat().st_size + 500

        def download(
            _s3: object, _object_def: object, destination: pathlib.Path
        ) -> pathlib.Path:
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(payload.read_bytes())
            return destination

        context = _context(_DELIVERY.to_tags())
        with (
            mock.patch.object(
                _factory._snowflake, "Client", return_value=manifest
            ),
            mock.patch.object(
                _factory._storage, "read_sidecar", return_value=_DELIVERY
            ),
            mock.patch.object(
                _factory._storage, "download", side_effect=download
            ),
            mock.patch.object(_factory._loading, "load") as load,
        ):
            _body(_assets()["acme_pickslip_raw_in_s3"])(
                context, reader, mock.MagicMock(), mock.MagicMock()
            )
            with pytest.raises(dagster.Failure, match="units"):
                _body(_assets()["acme_pickslip_table"])(
                    context, mock.MagicMock(), mock.MagicMock()
                )
        load.assert_not_called()
        row = manifest.row(_DELIVERY.key)
        assert (row["status"], row["rows_loaded"], row["rows_deleted"]) == (
            "LOADED",
            5,
            2,
        )


class TestReadableCheck:
    """Tests that unreadable cells never stay a log line."""

    @staticmethod
    def _staged(unreadable: dict[str, int], rows: int) -> _factory.Staged:
        """A run that parsed `rows` rows."""
        return _factory.Staged([], {"k": rows}, (), (), unreadable)

    def test_all_readable_passes(self) -> None:
        """Nothing was lost."""
        assert _factory.readable_check(self._staged({}, 100)).passed

    def test_a_stray_cell_warns(self) -> None:
        """One bad cell in a thousand is a typo, not a broken column."""
        result = _factory.readable_check(self._staged({"units": 1}, 1000))
        assert not result.passed
        assert result.severity == dagster.AssetCheckSeverity.WARN

    def test_a_lost_column_errors(self) -> None:
        """812 money values NULL out of 900 is a type mismatch."""
        result = _factory.readable_check(
            self._staged({"original_total_value": 812}, 900)
        )
        assert not result.passed
        assert result.severity == dagster.AssetCheckSeverity.ERROR
        unreadable = cast(
            dagster.JsonMetadataValue, result.metadata["unreadable_cells"]
        )
        assert unreadable.data == {"original_total_value": 812}
