"""Unit tests for sharkninja.claude_analytics._api._one_day_window."""

from sharkninja.claude_analytics._api import _one_day_window


class TestOneDayWindow:
    """Tests for _one_day_window edge cases."""

    def test_normal_date(self) -> None:
        """Mid-month date produces correct 24-hour UTC window."""
        start, end = _one_day_window("2026-05-10")
        assert start == "2026-05-10T00:00:00Z"
        assert end == "2026-05-11T00:00:00Z"

    def test_month_boundary(self) -> None:
        """Last day of month rolls into next month."""
        start, end = _one_day_window("2026-01-31")
        assert start == "2026-01-31T00:00:00Z"
        assert end == "2026-02-01T00:00:00Z"

    def test_year_boundary(self) -> None:
        """Dec 31 rolls into Jan 1 of the next year."""
        start, end = _one_day_window("2025-12-31")
        assert start == "2025-12-31T00:00:00Z"
        assert end == "2026-01-01T00:00:00Z"

    def test_leap_day(self) -> None:
        """Feb 29 on a leap year rolls into Mar 1."""
        start, end = _one_day_window("2028-02-29")
        assert start == "2028-02-29T00:00:00Z"
        assert end == "2028-03-01T00:00:00Z"
