"""Unit tests for color utilities."""

from typing import Final

import pytest

from sharkninja.dtc_pricing import _color

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_BYTE: Final = 2**8
_WHITE_HEX: Final = "00000000"
_BLACK_HEX: Final = "FFFFFFFF"
_BLUES: Final = (
    16247773,
    12874308,
    15917529,
    15189684,
    14395790,
    9851952,
    6567712,
    6968388,
    14998742,
    13285804,
    11573124,
    5193523,
    3484450,
    13998939,
    15652797,
    15123099,
    11892015,
    7884319,
    6299648,
    12611584,
    15773696,
)
_GREENS: Final = (
    14348258,
    5287936,
    5296274,
    4697456,
    11854022,
    9359529,
    3506772,
    2315831,
)
_PURPLE: Final = 16744639


def test_is_blue() -> None:
    """Tests the function ``is_blue``."""

    assert not _color.is_blue(_WHITE_HEX)
    assert not _color.is_blue(_BLACK_HEX)
    for blue in _BLUES:
        argb_hex = _excel_long_to_argb_hex(blue)
        assert _color.is_blue(argb_hex)
    for green in _GREENS:
        argb_hex = _excel_long_to_argb_hex(green)
        assert not _color.is_blue(argb_hex)
    purple_hex = _excel_long_to_argb_hex(_PURPLE)
    assert not _color.is_blue(purple_hex)


def test_is_purple() -> None:
    """Tests the function `is_purple`."""
    assert not _color.is_purple(_WHITE_HEX)
    assert not _color.is_purple(_BLACK_HEX)
    for blue in _BLUES:
        argb_hex = _excel_long_to_argb_hex(blue)
        assert not _color.is_purple(argb_hex)
    for green in _GREENS:
        argb_hex = _excel_long_to_argb_hex(green)
        assert not _color.is_purple(argb_hex)
    purple_hex = _excel_long_to_argb_hex(_PURPLE)
    assert _color.is_purple(purple_hex)


def test_argb_hex_to_rgb_int() -> None:
    """Tests the function ``_argb_hex_to_rgb_int``."""

    rgb = _color._argb_hex_to_rgb_int("FFDDEBF7")
    assert rgb == _color.RedGreenBlue(red=221, green=235, blue=247)

    with pytest.raises(ValueError):
        _color._argb_hex_to_rgb_int("FFF7")


def test_excel_long_to_argb_hex() -> None:
    """Tests the helper ``_excel_long_to_argb_hex``."""

    assert _excel_long_to_argb_hex(16247773) == "FFDDEBF7"
    assert _excel_long_to_argb_hex(14348258) == "FFE2EFDA"
    assert _excel_long_to_argb_hex(16777215) == "FFFFFFFF"
    assert _excel_long_to_argb_hex(0) == "FF000000"


def _excel_long_to_argb_hex(excel_long: int) -> str:
    """Converts Excel long integer color to ARGB hex string."""

    rgb = _excel_long_to_rgb(excel_long)
    return f"FF{rgb.red:02X}{rgb.green:02X}{rgb.blue:02X}"


def _excel_long_to_rgb(excel_long: int) -> _color.RedGreenBlue:
    """Converts Excel long integer color into RGB integers."""

    red = excel_long % _BYTE
    green = (excel_long // _BYTE) % _BYTE
    blue = (excel_long // (_BYTE**2)) % _BYTE

    return _color.RedGreenBlue(red=red, green=green, blue=blue)
