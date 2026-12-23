"""Tests the manifest's writes, its status rules and its queries."""

import datetime
import pathlib
from typing import Any, Final
from unittest import mock

import pytest

from sharkninja.vendor_email import _constants, _manifest
from tests.unit.vendor_email import _helpers, _manifest_db

_SQL: Final = pathlib.Path(_manifest.__file__).parent / "sql"


class TestFields:
    """Tests the literals a manifest write renders."""

    def test_escapes_values_and_renders_absent_ones_as_null(self) -> None:
        """A sender-chosen name must not end its literal."""
        rendered = _manifest.fields(
            _entry(
                delivery=_helpers.delivery(attachment_name="O'Brien\\x.csv"),
                reason="",
                rows_loaded=None,
            )
        )
        assert rendered["attachment_name"] == "'O''Brien\\\\x.csv'"
        assert rendered["status_reason"] == "NULL"
        assert rendered["rows_loaded"] == "NULL"
        assert rendered["status"] == "'LOADED'"
        assert rendered["received_date"] == "'2026-10-07'"

    def test_a_quarantined_delivery_has_no_feed_but_names_candidates(
        self,
    ) -> None:
        """Two-feed matches record both, for the operator."""
        rendered = _manifest.fields(
            _entry(
                delivery=_helpers.delivery(
                    feed_id=_constants.QUARANTINE_FEED_ID
                ),
                status=_manifest.Status.QUARANTINED,
                candidates=("a", "b"),
            )
        )
        assert rendered["feed_id"] == "NULL"
        assert rendered["candidate_feeds"] == "'a,b'"

    def test_a_fetched_empty_file_records_size_zero(self) -> None:
        """Only an unfetched delivery, with no digest, has no size."""
        fetched = _helpers.delivery(content_sha256="ab" * 32, size_bytes=0)
        assert _manifest.fields(_entry(delivery=fetched))["size_bytes"] == "0"
        assert (
            _manifest.fields(_entry(delivery=_helpers.delivery()))[
                "size_bytes"
            ]
            == "NULL"
        )

    def test_only_a_load_records_row_counts(self) -> None:
        """No other write has rows in the table, so its counts are NULL."""
        failed = _entry(
            status=_manifest.Status.FAILED, rows_loaded=5, rows_deleted=2
        )
        rendered = _manifest.fields(failed)
        assert (rendered["rows_loaded"], rendered["rows_deleted"]) == (
            "NULL",
            "NULL",
        )

    def test_every_merge_placeholder_is_rendered(self) -> None:
        """A placeholder the code never fills fails only in Snowflake."""
        script = (_SQL / "merge_manifest_row.sql").read_text(encoding="utf-8")
        rendered = script.format_map(_manifest.fields(_entry()))
        assert "{" not in rendered and "}" not in rendered


class TestWrites:
    """Tests what a write sends to Snowflake."""

    def test_ensure_bounds_the_lock_wait_and_creates_the_table(
        self,
    ) -> None:
        """A check's fresh connection has no schema selected, and a write
        must not wait 12 hours behind another run's lock."""
        client = mock.MagicMock()
        _manifest.ensure(client)
        client.create_and_set_schema.assert_called_once_with()
        assert client.execute_domain_script.call_args_list == [
            mock.call("set_lock_timeout"),
            mock.call("create_table_manifest"),
        ]

    def test_record_all_writes_one_row_per_delivery(self) -> None:
        """A replayed day records every delivery it loaded."""
        client = mock.MagicMock()
        first = _helpers.delivery()
        second = _helpers.delivery(key="k2")
        _manifest.record_all(
            client,
            [first, second],
            _manifest.Status.LOADED,
            "run-1",
            _manifest.RowCounts({first.key: 3}),
        )
        calls = client.execute_domain_script.call_args_list
        assert [call.args[0] for call in calls] == ["merge_manifest_row"] * 2
        assert calls[0].args[1]["rows_loaded"] == "3"
        assert calls[1].args[1]["rows_loaded"] == "NULL"
        assert calls[0].args[1]["rows_deleted"] == "NULL"

    def test_record_all_writes_the_rows_snowflake_deleted(self) -> None:
        """A single delivery's manifest row carries what the replace
        removed, so an audit can spot a COPY shortfall."""
        client = mock.MagicMock()
        delivery = _helpers.delivery()
        _manifest.record_all(
            client,
            [delivery],
            _manifest.Status.LOADED,
            "run-1",
            _manifest.RowCounts({delivery.key: 5}, {delivery.key: 4}),
        )
        rendered = client.execute_domain_script.call_args.args[1]
        assert (rendered["rows_loaded"], rendered["rows_deleted"]) == (
            "5",
            "4",
        )


class TestQueries:
    """Tests reading answers back, whichever cursor shape returns them."""

    def test_quarantined_count(self) -> None:
        """The count is a number, and zero when absent."""
        client = mock.MagicMock()
        client.execute_domain_script.return_value = [(3,)]
        assert _manifest.quarantined_count(client, 30) == 3
        assert client.execute_domain_script.call_args.args[1] == {
            "lookback_days": "30"
        }

    def test_quarantined_count_reads_a_mapping_row_or_nothing(self) -> None:
        """A dict cursor returns a mapping. No row reads as zero."""
        client = mock.MagicMock()
        client.execute_domain_script.return_value = [{"QUARANTINED": 2}]
        assert _manifest.quarantined_count(client, 30) == 2
        client.execute_domain_script.return_value = []
        assert _manifest.quarantined_count(client, 30) == 0


class TestScripts:
    """Tests the manifest's SQL invariants."""

    def test_the_table_has_the_mandatory_loaded_at(self) -> None:
        """AGENTS.md: every table carries `_loaded_at`."""
        client = _manifest_db.Client()
        _manifest.ensure(client)
        columns = {
            row["name"]: row["notnull"]
            for row in client.connection.execute("PRAGMA table_info(manifest)")
        }
        assert columns["_loaded_at"] == 1

    def test_the_quarantine_count_reads_status_and_lookback(self) -> None:
        """Only recent QUARANTINED rows count. Loaded, dismissed and old
        rows do not."""
        client = _manifest_db.Client()
        _manifest.ensure(client)
        now = datetime.datetime.now(datetime.timezone.utc)
        for key, status, age_days in (
            ("q1", _manifest.Status.QUARANTINED, 1),
            ("q2", _manifest.Status.QUARANTINED, 60),
            ("l1", _manifest.Status.LOADED, 1),
            ("d1", _manifest.Status.QUARANTINED, 1),
        ):
            delivery = _helpers.delivery(
                key=key,
                attachment_id=key,
                received_at=now - datetime.timedelta(days=age_days),
            )
            _manifest.record(client, _entry(delivery=delivery, status=status))
        client.connection.execute(
            "UPDATE manifest SET status = 'DISMISSED' WHERE attachment_key = 'd1'"
        )
        assert _manifest.quarantined_count(client, 30) == 1

    def test_the_quarantine_cutoff_holds_within_the_cutoff_day(self) -> None:
        """An hour either side of the cutoff decides it, on the same day."""
        client = _manifest_db.Client()
        _manifest.ensure(client)
        cutoff = datetime.datetime.now(
            datetime.timezone.utc
        ) - datetime.timedelta(days=30)
        for key, status, hours in (
            ("q_in", _manifest.Status.QUARANTINED, 1),
            ("q_out", _manifest.Status.QUARANTINED, -1),
        ):
            delivery = _helpers.delivery(
                key=key,
                message_id=key,
                attachment_id=key,
                received_at=cutoff + datetime.timedelta(hours=hours),
            )
            _manifest.record(client, _entry(delivery=delivery, status=status))
        assert _manifest.quarantined_count(client, 30) == 1


class TestStatusPrecedence:
    """Tests that a delivery's status never moves back from LOADED."""

    @pytest.mark.parametrize(
        "status",
        [
            _manifest.Status.LANDED,
            _manifest.Status.FAILED,
            _manifest.Status.QUARANTINED,
        ],
    )
    def test_only_a_load_moves_a_loaded_delivery(
        self, status: _manifest.Status
    ) -> None:
        """Its rows are in the table until a load replaces them, so a
        re-fetch, a refusal or a quarantine leaves it LOADED."""
        client, loaded = self._loaded()
        _manifest.record(
            client,
            loaded._replace(
                status=status,
                run_id="run-2",
                reason="refused",
                raw_s3_uri="s3://bucket/again",
                rows_loaded=None,
                rows_deleted=None,
            ),
        )
        row = client.row(loaded.delivery.key)
        assert (
            row["status"],
            row["status_reason"],
            row["dagster_run_id"],
        ) == (
            "LOADED",
            None,
            "run-1",
        )
        assert row["raw_s3_uri"] == "s3://bucket/again"
        assert (row["rows_loaded"], row["rows_deleted"]) == (5, 2)

    def test_a_reload_moves_a_loaded_delivery(self) -> None:
        """A re-run or replay of the load replaces the row's run id."""
        client, loaded = self._loaded()
        _manifest.record(client, loaded._replace(run_id="run-2"))
        assert client.row(loaded.delivery.key)["dagster_run_id"] == "run-2"

    def test_until_loaded_the_latest_write_wins(self) -> None:
        """LANDED, FAILED and QUARANTINED replace one another."""
        client = _manifest_db.Client()
        _manifest.ensure(client)
        entry = _entry(status=_manifest.Status.FAILED, reason="bad")
        _manifest.record(client, entry)
        _manifest.record(
            client, entry._replace(status=_manifest.Status.LANDED, reason="")
        )
        row = client.row(entry.delivery.key)
        assert (row["status"], row["status_reason"]) == ("LANDED", None)

    def test_a_dismissed_delivery_stays_dismissed_until_loaded(self) -> None:
        """A re-run quarantine does not undo a manual DISMISSED. A load
        changes it."""
        client = _manifest_db.Client()
        _manifest.ensure(client)
        entry = _entry(status=_manifest.Status.QUARANTINED, reason="x")
        _manifest.record(client, entry)
        client.connection.execute(
            "UPDATE manifest SET status = 'DISMISSED' "
            "WHERE status = 'QUARANTINED'"
        )
        _manifest.record(client, entry._replace(run_id="run-2"))
        assert client.row(entry.delivery.key)["status"] == "DISMISSED"
        _manifest.record(client, _entry())
        assert client.row(entry.delivery.key)["status"] == "LOADED"

    @staticmethod
    def _loaded() -> tuple[_manifest_db.Client, _manifest.Entry]:
        """A manifest holding one delivery, LANDED and then LOADED."""
        client = _manifest_db.Client()
        _manifest.ensure(client)
        loaded = _entry(rows_loaded=5, rows_deleted=2)
        _manifest.record(
            client, loaded._replace(status=_manifest.Status.LANDED)
        )
        _manifest.record(client, loaded)
        return client, loaded


class TestRowCounts:
    """Tests that a row's counts come from the write that set its status."""

    def test_a_reload_replaces_both_counts(self) -> None:
        """A replay knows no per-delivery deletes, so it records none
        rather than keeping the first load's."""
        client = self._client(
            _entry(rows_loaded=5, rows_deleted=2),
            _entry(run_id="run-2", rows_loaded=7, rows_deleted=None),
        )
        assert self._counts(client, _entry().delivery.key) == (7, None)

    def test_a_failure_of_a_delivery_never_loaded_has_no_counts(
        self,
    ) -> None:
        """Nothing of it is in the table."""
        client = self._client(
            _entry(status=_manifest.Status.LANDED, rows_loaded=None),
            _entry(status=_manifest.Status.FAILED, rows_loaded=None),
        )
        assert self._counts(client, _entry().delivery.key) == (None, None)

    def test_a_held_write_keeps_the_counts_of_the_load(self) -> None:
        """The row stays LOADED, so it keeps the counts of the load that
        made it so."""
        client = self._client(
            _entry(rows_loaded=5, rows_deleted=2),
            _entry(status=_manifest.Status.FAILED, rows_loaded=None),
        )
        assert self._counts(client, _entry().delivery.key) == (5, 2)

    def test_a_replay_records_the_counts_of_each_delivery(self) -> None:
        """Each reloaded delivery gets its parsed count. None keeps a
        deleted count from its earlier load."""
        first = _entry(rows_loaded=5, rows_deleted=2)
        second_delivery = _helpers.delivery(
            message_id="msg-2", key="k2", content_sha256="cd" * 32
        )
        second = first._replace(
            delivery=second_delivery, rows_loaded=3, rows_deleted=1
        )
        client = self._client(first, second)
        _manifest.record_all(
            client,
            [first.delivery, second_delivery],
            _manifest.Status.LOADED,
            "run-2",
            _manifest.RowCounts({first.delivery.key: 6, "k2": 3}),
        )
        assert self._counts(client, first.delivery.key) == (6, None)
        assert self._counts(client, "k2") == (3, None)

    @staticmethod
    def _client(*entries: _manifest.Entry) -> _manifest_db.Client:
        """A manifest holding these writes, in order."""
        client = _manifest_db.Client()
        _manifest.ensure(client)
        for entry in entries:
            _manifest.record(client, entry)
        return client

    @staticmethod
    def _counts(client: _manifest_db.Client, key: str) -> tuple[Any, Any]:
        """A delivery's rows loaded and deleted."""
        row = client.row(key)
        return row["rows_loaded"], row["rows_deleted"]


def _entry(**overrides: Any) -> _manifest.Entry:
    """A LOADED entry for the default delivery."""
    entry = _manifest.Entry(
        _helpers.delivery(content_sha256="ab" * 32, size_bytes=10),
        _manifest.Status.LOADED,
        "run-1",
        rows_loaded=5,
    )
    return entry._replace(**overrides)
