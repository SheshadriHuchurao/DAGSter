"""Geographic information."""

import dataclasses
import string
import zoneinfo
from typing import Final


@dataclasses.dataclass(frozen=True)
class Country:
    """Represents a country."""

    code: str
    currency: str
    time_zone: zoneinfo.ZoneInfo
    excel_file_name_template: string.Template | None = None

    def __post_init__(self) -> None:
        if len(self.code) != 2:
            raise ValueError("Country code must be 2 characters long.")
        if len(self.currency) != 3:
            raise ValueError("Currency must be 3 characters long.")


UNITED_STATES: Final = Country(
    code="US",
    currency="USD",
    time_zone=zoneinfo.ZoneInfo("America/Los_Angeles"),
    excel_file_name_template=string.Template(
        "CY${year}-DTC-Promo-Calendar.xlsm"
    ),
)
CANADA: Final = Country(
    code="CA",
    currency="CAD",
    time_zone=zoneinfo.ZoneInfo("America/Toronto"),
)
MEXICO: Final = Country(
    code="MX",
    currency="MXN",
    time_zone=zoneinfo.ZoneInfo("America/Mexico_City"),
)
