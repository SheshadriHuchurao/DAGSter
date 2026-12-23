"""Tests the only code that writes to the shared mailbox."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

import datetime
from collections.abc import Callable
from typing import Any, Final, cast
from unittest import mock

import pytest

import dagster
from sharkninja.common import env_id
from sharkninja.vendor_email import _constants, cleanup
from sharkninja.vendor_email import definitions as vendor_email_definitions
from sharkninja.vendor_email import sensors
from tests.unit.vendor_email import _definitions

_LOGGER: Final = mock.MagicMock()
_BODY: Final = cast(
    Callable[..., Any],
    cast(Any, cleanup.delete_old_mail.compute_fn).decorated_fn,
)


class TestGuard:
    """Tests that nothing outside PROD can touch the mailbox."""

    def test_refuses_outside_prod(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Branch deployments run schedules too."""
        monkeypatch.setattr(env_id, "environment", env_id.Environment.STG)
        mover = mock.MagicMock()
        _BODY(mock.MagicMock(), cleanup.CleanupConfig(), mover)
        assert not mover.method_calls

    def test_a_prod_dry_run_deletes_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The op body itself, run in PROD, only lists while dry."""
        monkeypatch.setattr(env_id, "environment", env_id.Environment.PROD)
        mover = _mover("m1")
        _BODY(mock.MagicMock(), cleanup.CleanupConfig(dry_run=True), mover)
        mover.list_received_before.assert_called_once()
        mover.delete_permanently.assert_not_called()

    def test_refuses_an_age_below_the_floor(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A mistyped config must not delete mail younger than the floor."""
        monkeypatch.setattr(env_id, "environment", env_id.Environment.PROD)
        mover = mock.MagicMock()
        with pytest.raises(dagster.Failure, match="floor"):
            _BODY(
                mock.MagicMock(),
                cleanup.CleanupConfig(min_age_days=3),
                mover,
            )
        assert not mover.method_calls

    def test_the_default_deletes_mail_older_than_14_days(self) -> None:
        """Live by default. `dry_run: true` in the run config only logs."""
        assert not cleanup.CleanupConfig().dry_run
        assert cleanup.CleanupConfig().min_age_days == 14


class TestClean:
    """Tests which messages are deleted."""

    def test_deletes_every_message_received_before_the_cutoff(self) -> None:
        """Any old mail goes, loaded or not. The cutoff is the age ago."""
        mover = _mover("m1", "m2")
        before = datetime.datetime.now(datetime.timezone.utc)
        outcome = cleanup.clean(mover, cleanup.CleanupConfig(), _LOGGER)
        after = datetime.datetime.now(datetime.timezone.utc)
        assert outcome == cleanup.Outcome(deleted=2, would_delete=0, gone=0)
        cutoff = mover.list_received_before.call_args.args[0]
        age = datetime.timedelta(days=14)
        assert before - age <= cutoff <= after - age
        assert [
            c.args[0] for c in mover.delete_permanently.call_args_list
        ] == ["m1", "m2"]

    def test_a_dry_run_deletes_nothing(self) -> None:
        """A dry run only counts."""
        mover = _mover("m1", "m2")
        outcome = cleanup.clean(
            mover, cleanup.CleanupConfig(dry_run=True), _LOGGER
        )
        assert outcome == cleanup.Outcome(deleted=0, would_delete=2, gone=0)
        mover.delete_permanently.assert_not_called()

    def test_a_message_gone_at_the_delete_is_counted(self) -> None:
        """Someone deleted it between the listing and the delete."""
        mover = _mover("m1")
        mover.delete_permanently.return_value = False
        outcome = cleanup.clean(mover, cleanup.CleanupConfig(), _LOGGER)
        assert outcome == cleanup.Outcome(deleted=0, would_delete=0, gone=1)


class TestSchedule:
    """Tests that the cleanup is the module's only schedule."""

    def test_daily_respecting_the_environment(self) -> None:
        """No backstop schedule exists."""
        schedule = _definitions.DEFS.resolve_schedule_def(
            "vendor_email_mailbox_cleanup_schedule"
        )
        assert schedule.cron_schedule == "0 6 * * *"
        assert schedule.default_status.value == (
            sensors.default_status(env_id.environment).value
        )
        assert len(list(vendor_email_definitions.defs.schedules or [])) == 1

    def test_the_job_is_tagged_and_named_for_the_domain(self) -> None:
        """Keeps the repo's job naming and `domain` tag."""
        job = cleanup.vendor_email_mailbox_cleanup
        assert job.name == "vendor_email_mailbox_cleanup"
        assert job.tags == {"domain": "vendor_email"}

    def test_the_delete_op_is_retried(self) -> None:
        """A transient Graph fault reruns the op. The rerun lists
        the mailbox again."""
        op = cleanup.delete_old_mail
        assert op.retry_policy == _constants.LOAD_RETRY_POLICY


def _mover(*message_ids: str) -> mock.MagicMock:
    """A mover whose mailbox lists these old messages."""
    mover = mock.MagicMock()
    mover.list_received_before.return_value = message_ids
    mover.delete_permanently.return_value = True
    return mover
