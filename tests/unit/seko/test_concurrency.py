"""Tests that invoices running at the same time stay out of each other's files.

Every other test in this suite runs one invoice at a time, which is why
nothing caught the fault these cover: the chain handed a local path from
one asset to the next, Dagster stored it under the asset's own key, and
the assets carry no partition. One key per job, so with invoices running
together the last writer won and the others read a path belonging to a
run that was not theirs. Sixty invoices were requested on the first production
tick and forty-eight failed that way, each looking in another run's
scratch directory for another invoice's workbook.

The paths are derived from the run id now rather than passed along, so
two runs cannot name the same file. These tests hold that property by
putting both runs' files on disk at once and checking each asset reaches
for its own.
"""

import logging
import os
import pathlib
import time
from collections.abc import Callable
from typing import Any, Final, cast
from unittest import mock

import pytest

import dagster
from sharkninja.common import division
from sharkninja.seko import _constants
from sharkninja.seko.assets import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_OUR_ACCOUNT: Final = "TEST00000ORD"
_RUN_A: Final = "aaaaaaaa-1111-4111-8111-aaaaaaaaaaaa"
_RUN_B: Final = "bbbbbbbb-2222-4222-8222-bbbbbbbbbbbb"
_INVOICE_A: Final = "SEK202628-SHA 07-06 $17,621.90 .xls"
_INVOICE_B: Final = "SEK202629-SHA 07-13 $12,740.92 .xls"


@pytest.fixture(autouse=True)
def _account(monkeypatch: pytest.MonkeyPatch) -> None:
    """The account the module checks against, which is not committed."""
    monkeypatch.setenv(_constants.ACCOUNT_NUMBER_VAR, _OUR_ACCOUNT)


@pytest.fixture(autouse=True)
def _scratch_under_tmp(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keeps both runs' scratch directories inside the test's own tmp."""
    monkeypatch.setattr(_common, "_DOWNLOAD_DIR", tmp_path / "tmp_seko")


def _run(run_id: str, invoice: str) -> mock.MagicMock:
    """A run carrying the tags the sensor would have set."""
    run = mock.MagicMock(spec=dagster.DagsterRun)
    run.run_id = run_id
    run.tags = {_common.INVOICE_TAG: invoice}
    return run


def _asset_fn(region: _constants.Region, index: int) -> Callable[..., None]:
    """One built asset's body, unwrapped from its decorator."""
    built = _common.build_invoice_assets(region)[index]
    return cast(
        Callable[..., None], cast(Any, built.op.compute_fn).decorated_fn
    )


def _context(run_id: str, invoice: str) -> mock.MagicMock:
    context = mock.MagicMock()
    context.run = _run(run_id, invoice)
    context.run_id = run_id
    return context


class TestDerivedPathsAreDisjoint:
    """Tests that two runs can never name the same file."""

    def test_two_runs_have_different_workbook_paths(self) -> None:
        """Two runs of different invoices never share a workbook path."""
        a = _common.workbook_path_for(_run(_RUN_A, _INVOICE_A))
        b = _common.workbook_path_for(_run(_RUN_B, _INVOICE_B))
        assert a != b

    def test_the_same_invoice_in_two_runs_still_differs(self) -> None:
        """The run id, not the invoice, is what keeps them apart.

        The same invoice legitimately runs twice -- a retry, or a
        deliberate reload -- and those must not share a file either.
        """
        a = _common.workbook_path_for(_run(_RUN_A, _INVOICE_A))
        b = _common.workbook_path_for(_run(_RUN_B, _INVOICE_A))
        assert a != b
        assert _RUN_A in str(a) and _RUN_B in str(b)

    def test_gzipped_paths_are_disjoint_too(self) -> None:
        """The gzipped CSV is scoped to the run in the same way."""
        a = _common.gzipped_path_for(_run(_RUN_A, _INVOICE_A))
        b = _common.gzipped_path_for(_run(_RUN_B, _INVOICE_B))
        assert a != b

    def test_a_run_without_the_invoice_tag_fails_loudly(self) -> None:
        """Guessing a name would put rows under a `_file_name` neither
        the pre-load guard nor the duplicate check can match."""
        run = mock.MagicMock(spec=dagster.DagsterRun)
        run.run_id, run.tags = _RUN_A, {}
        with pytest.raises(dagster.Failure, match=_common.INVOICE_TAG):
            _common.workbook_path_for(run)


class TestAnAssetReachesForItsOwnFile:
    """Tests each asset with both runs' files present on disk at once.

    This is the shape of the production failure: two runs in flight,
    both files on disk, and an asset that took the wrong one.
    """

    @staticmethod
    def _place(run_id: str, invoice: str, body: bytes) -> pathlib.Path:
        path = _common.workbook_path_for(_run(run_id, invoice))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        return path

    def test_the_raw_copy_uploads_this_run_s_workbook(self) -> None:
        """Both runs carry the SAME invoice name, so only the run id
        tells their files apart. A path that is not scoped to the run
        has the second write clobber the first, and this run uploads
        bytes belonging to the other."""
        region = _constants.UNITED_STATES
        mine = self._place(_RUN_A, _INVOICE_A, b"mine")
        theirs = self._place(_RUN_B, _INVOICE_A, b"theirs")
        fn = _asset_fn(region, 1)
        with mock.patch.object(_common.utils, "upload_file_to_s3") as upload:
            fn(_context(_RUN_A, _INVOICE_A), mock.MagicMock())
        uploaded = upload.call_args.args[2]
        assert uploaded == mine
        assert uploaded != theirs
        assert uploaded.read_bytes() == b"mine"

    def test_the_gzipped_csv_is_written_for_this_run(self) -> None:
        """The CSV is written under this run's directory, not another's."""
        region = _constants.UNITED_STATES
        # Both runs' workbooks are present, as they would be in flight.
        self._place(_RUN_A, _INVOICE_A, b"mine")
        self._place(_RUN_B, _INVOICE_A, b"theirs")
        fn = _asset_fn(region, 2)
        frame = mock.MagicMock()
        frame.__len__.return_value = 3
        written: list[pathlib.Path] = []

        def _record(_frame: object, path: pathlib.Path) -> None:
            written.append(path)

        def _gzip(path: pathlib.Path) -> pathlib.Path:
            target = path.with_suffix(path.suffix + ".gz")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(b"")
            return target

        with mock.patch.object(
            _common, "parse_workbook", return_value=frame
        ), mock.patch.object(
            _common.utils, "write_data_frame_to_csv", side_effect=_record
        ), mock.patch.object(
            _common.utils,
            "gzip_file_deterministically",
            side_effect=_gzip,
        ):
            fn(_context(_RUN_A, _INVOICE_A))
        assert _RUN_A in str(written[0])
        assert _RUN_B not in str(written[0])

    def test_the_load_stages_this_run_s_csv(self) -> None:
        """The COPY stages this run's CSV, not one beside it."""
        region = _constants.UNITED_STATES
        for run_id, invoice in ((_RUN_A, _INVOICE_A), (_RUN_B, _INVOICE_A)):
            path = _common.gzipped_path_for(_run(run_id, invoice))
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"")
        fn = _asset_fn(region, 4)
        client = mock.MagicMock()
        context = _context(_RUN_A, _INVOICE_A)
        context.run.tags[_common.FORCE_RELOAD_TAG] = ""
        with mock.patch.object(
            _common.sn_snowflake, "Client", return_value=client
        ), mock.patch.object(
            _common, "_rows_already_loaded", return_value=0
        ), mock.patch.object(
            _common, "_log_rows_loaded"
        ):
            fn(context, mock.MagicMock(), mock.MagicMock())
        staged = client.copy_file_into_table.call_args.kwargs[
            "local_file_path"
        ]
        assert _RUN_A in str(staged)
        assert _RUN_B not in str(staged)
        assert str(staged).endswith(division.COMPRESSED_CSV)


class TestTheWorkingDirectoryIsSweptUp:
    """Tests that finished runs' directories do not accumulate.

    Nothing removes a directory at the end of its own run, because the
    asset checks read the gzipped CSV back and their ordering against
    the table asset is not guaranteed. A later run sweeps instead.
    """

    @staticmethod
    def _aged(run_id: str, seconds_old: float) -> pathlib.Path:
        path = _common.scratch_dir(run_id)
        path.mkdir(parents=True, exist_ok=True)
        (path / "invoice.xls").write_bytes(b"x")
        stamp = time.time() - seconds_old
        os.utime(path, (stamp, stamp))
        return path

    def test_a_directory_past_the_window_is_removed(self) -> None:
        """A run that finished yesterday leaves nothing behind."""
        old = self._aged("old", _constants.SCRATCH_RETENTION_SECONDS + 60)
        assert _common.sweep_stale_scratch(logging.getLogger("t")) == 1
        assert not old.exists()

    def test_a_directory_inside_the_window_is_left_alone(self) -> None:
        """A run still in flight keeps its files.

        This is the case that matters: sweeping on age is only safe
        while the window is far longer than a run.
        """
        live = self._aged("live", 60)
        assert _common.sweep_stale_scratch(logging.getLogger("t")) == 0
        assert (live / "invoice.xls").exists()

    def test_an_absent_root_is_not_an_error(self) -> None:
        """The first run on a fresh deployment has nothing to sweep."""
        assert _common.sweep_stale_scratch(logging.getLogger("t")) == 0


class TestAMissingFileNamesTheAssumption:
    """Tests the failure raised when a handover file is not there.

    The chain passes files between its assets on local disk, so it takes
    for granted that a run's steps share one machine. If that ever stops
    being true the failure should say so rather than surfacing as a bare
    FileNotFoundError.
    """

    def test_a_present_file_passes_straight_through(self) -> None:
        """Nothing is in the way when the file is where it should be."""
        path = _common.workbook_path_for(_run(_RUN_A, _INVOICE_A))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")
        assert _common.written_earlier(path, "upstream") == path

    def test_a_missing_file_says_what_was_assumed(self) -> None:
        """The failure names the asset and the assumption, not just a path."""
        path = _common.workbook_path_for(_run(_RUN_A, _INVOICE_A))
        with pytest.raises(dagster.Failure) as raised:
            _common.written_earlier(path, "seko_us_shipment_invoice_local")
        message = str(raised.value)
        assert "seko_us_shipment_invoice_local" in message
        assert "executor" in message
        assert "S3" in message
        # The likelier cause in practice, and the one an operator hits
        # while recovering: re-execution from failure.
        assert "re-execution from failure" in message
