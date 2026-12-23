"""Tests the guard deciding whether an invoice is copied at all."""

import pathlib
from collections.abc import Callable
from typing import Any, Final, cast
from unittest import mock

import pytest

from sharkninja.common import division
from sharkninja.seko import _constants
from sharkninja.seko.assets import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_OUR_ACCOUNT: Final = "TEST00000ORD"


@pytest.fixture(autouse=True)
def _account(monkeypatch: pytest.MonkeyPatch) -> None:
    """The account the module checks against, which is not committed."""
    monkeypatch.setenv(_constants.ACCOUNT_NUMBER_VAR, _OUR_ACCOUNT)


class TestTheLoadGuard:
    """Tests the branch deciding whether an invoice is copied at all.

    The table is append-only, so this is the only thing standing
    between a redelivered invoice and its money being counted twice.
    """

    @staticmethod
    def _load_asset() -> Callable[..., None]:
        """The Snowflake-loading asset, as a plain function."""
        built = _common.build_invoice_assets(_constants.UNITED_STATES)
        # The asset body, unwrapped from the decorator, so it can be
        # called with mocked resources rather than materialised.
        compute = cast(Any, built[-1].op.compute_fn)
        return cast(Callable[..., None], compute.decorated_fn)

    @staticmethod
    def _context(*, forced: bool = False) -> mock.MagicMock:
        """A context carrying the tags the sensor would have set."""
        context = mock.MagicMock()
        tags = {_common.INVOICE_TAG: "SEK202628-SHA.xls"}
        if forced:
            tags[_common.FORCE_RELOAD_TAG] = "true"
        context.run.tags = tags
        return context

    def _run(
        self,
        tmp_path: pathlib.Path,
        already: int,
        *,
        forced: bool = False,
    ) -> mock.MagicMock:
        """Runs the asset against a table already holding `already` rows."""
        gzipped = tmp_path / f"invoice{division.COMPRESSED_CSV}"
        gzipped.write_bytes(b"")
        client = mock.MagicMock()
        with mock.patch.object(
            _common.sn_snowflake, "Client", return_value=client
        ), mock.patch.object(
            _common, "_rows_already_loaded", return_value=already
        ), mock.patch.object(
            _common, "_log_rows_loaded"
        ), mock.patch.object(
            _common, "gzipped_path_for", return_value=gzipped
        ):
            self._load_asset()(
                self._context(forced=forced),
                mock.MagicMock(),
                mock.MagicMock(),
            )
        return client

    def test_copies_an_invoice_the_table_has_not_seen(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An invoice the table has never held is copied."""
        client = self._run(tmp_path, already=0)
        client.copy_file_into_table.assert_called_once()

    def test_refuses_to_copy_an_invoice_already_loaded(
        self, tmp_path: pathlib.Path
    ) -> None:
        """An invoice already in the table is not copied a second time."""
        client = self._run(tmp_path, already=59)
        client.copy_file_into_table.assert_not_called()

    def test_copies_again_when_the_run_demands_it(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The force tag overrides the guard, for a re-issued correction."""
        client = self._run(tmp_path, already=59, forced=True)
        client.copy_file_into_table.assert_called_once()

    def test_declares_the_table_before_asking_whether_it_is_loaded(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The table is declared before the guard reads it."""
        # The guard reads the table, which on a deployment's first
        # invoice does not exist yet.
        client = self._run(tmp_path, already=0)
        client.create_table_declare_schema.assert_called_once()
