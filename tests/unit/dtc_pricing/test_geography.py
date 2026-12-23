"""Tests the module `_geography`."""

import string
import zoneinfo

import pytest

from sharkninja.dtc_pricing import _geography


def test_country_requires_two_character_code() -> None:
    """Country validates that codes are two characters."""

    with pytest.raises(
        ValueError, match="Country code must be 2 characters long."
    ):
        _geography.Country(
            code="USA",
            currency="USD",
            time_zone=zoneinfo.ZoneInfo("America/New_York"),
            excel_file_name_template=string.Template("does_not_exist.xlsm"),
        )


def test_country_requires_three_character_currency() -> None:
    """Country validates that currencies are three characters."""

    with pytest.raises(
        ValueError, match="Currency must be 3 characters long."
    ):
        _geography.Country(
            code="US",
            currency="US",
            time_zone=zoneinfo.ZoneInfo("America/New_York"),
            excel_file_name_template=string.Template("does_not_exist.xlsm"),
        )
