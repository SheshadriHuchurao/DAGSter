"""This module contains tests of the module `enum`."""

import enum

from sharkninja.common import enum as sn_enum


def test_name_enum() -> None:
    """Tests the class `NameEnum`."""

    class Color(sn_enum.NameEnum):
        """An example of an upper-case enum."""

        RED = enum.auto()
        DARK_GRAY = enum.auto()

    assert Color.RED == "RED"
    assert Color.DARK_GRAY == "DARK_GRAY"
