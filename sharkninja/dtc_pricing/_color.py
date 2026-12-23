"""Color utilities for the DTC promo calendar."""

from __future__ import annotations

import dataclasses
from typing import Final

_HEXADECIMAL_BASE: Final = 16


@dataclasses.dataclass(frozen=True)
class RedGreenBlue:
    """Represents a color in RGB."""

    red: int
    green: int
    blue: int


def is_blue(argb_hex: str) -> bool:
    """Returns ``True`` if the color is "blue"."""

    rgb = _argb_hex_to_rgb_int(argb_hex)
    return rgb.blue > rgb.green >= rgb.red


def is_purple(argb_hex: str) -> bool:
    """Returns `True` if the color is "purple"."""
    rgb = _argb_hex_to_rgb_int(argb_hex)
    return rgb.blue >= rgb.red > rgb.green


def _argb_hex_to_rgb_int(argb_hex: str) -> RedGreenBlue:
    """Converts an ARGB hex code into RGB integers."""

    if len(argb_hex) != 8:
        raise ValueError("Hex code must be 8 characters (ARGB).")

    # Extract RGB. Ignore alpha.
    red = int(argb_hex[2:4], _HEXADECIMAL_BASE)
    green = int(argb_hex[4:6], _HEXADECIMAL_BASE)
    blue = int(argb_hex[6:8], _HEXADECIMAL_BASE)

    return RedGreenBlue(red=red, green=green, blue=blue)
