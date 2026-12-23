"""Tests the checks that report what a successful run does not show."""

# It is fine for tests to access protected members.
# pylint: disable=protected-access

from typing import Final, cast

import dagster
from sharkninja.common import env_id
from sharkninja.vendor_email import catalog
from sharkninja.vendor_email import definitions as vendor_email_definitions
from sharkninja.vendor_email import sensors
from sharkninja.vendor_email.assets import _checks, _factory
from tests.unit.vendor_email import _definitions, _helpers

_FEED: Final = _helpers.feed(max_hours_stale=6, cadence="every two hours")


class TestFreshness:
    """Tests the alertable signal for a feed gone completely silent."""

    def test_one_error_freshness_check_per_feed_table(self) -> None:
        """A sensor evaluates it. There is no backstop schedule."""
        (check,) = _checks.build_freshness_checks(_FEED)
        (key,) = check.check_keys
        assert key.asset_key.to_user_string() == "acme_pickslip_table"
        (spec,) = check.check_specs
        assert spec.metadata is not None
        params = spec.metadata["dagster/freshness_params"]
        assert params.data["lower_bound_delta_seconds"] == 6 * 3600

    def test_a_stopped_feed_has_no_freshness_check(self) -> None:
        """A vendor that stopped sending would fail the check forever."""
        stopped = _FEED._replace(max_hours_stale=None)
        assert not _checks.build_freshness_checks(stopped)

    def test_the_freshness_sensor_is_prod_only_and_registered(self) -> None:
        """No mail loads outside PROD, so the check would fail there."""
        sensor = _definitions.DEFS.resolve_sensor_def(
            "vendor_email_freshness_sensor"
        )
        assert sensor.default_status == sensors.default_status(
            env_id.environment
        )
        keys = {
            key.asset_key.to_user_string()
            for check in vendor_email_definitions.defs.asset_checks or []
            for key in check.check_keys
            if key.name == "freshness_check"
        }
        assert keys == {
            f"{feed.feed_id}_table"
            for feed in catalog.FEEDS
            if feed.max_hours_stale is not None
        }


class TestXlsLimit:
    """Tests the warning for an .xls sheet that may be cut."""

    def test_the_xls_limit_check_passes_when_no_file_is_cut(self) -> None:
        """No file at the row limit is a pass."""
        result = _factory.xls_limit_check(_factory.Staged([], {}, (), (), {}))
        assert (result.passed, result.severity) == (
            True,
            dagster.AssetCheckSeverity.WARN,
        )

    def test_the_xls_limit_check_warns_and_names_the_files(self) -> None:
        """A cut file warns, without blocking, and is named."""
        staged = _factory.Staged(
            [], {}, (), (), {}, truncated_files=("Output (1).xls",)
        )
        result = _factory.xls_limit_check(staged)
        assert (result.check_name, result.passed, result.severity) == (
            _factory.XLS_LIMIT_CHECK,
            False,
            dagster.AssetCheckSeverity.WARN,
        )
        assert "Output (1).xls" in (result.description or "")
        files = cast(
            dagster.JsonMetadataValue, result.metadata["xls_row_limit_files"]
        )
        assert files.data == ["Output (1).xls"]
