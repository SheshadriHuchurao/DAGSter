"""This module contains info about selling partner accounts.

See "Marketplace IDs"
<https://developer-docs.amazon.com/sp-api/docs/marketplace-ids>.
"""

import dataclasses
import enum
from typing import Final

from sharkninja.common import enum as sn_enum
from sharkninja.common import utils


class Region(sn_enum.NameEnum):
    """Loosely, a region of the world.

    The regions here correspond to the Amazon SP-API endpoints
    <https://developer-docs.amazon.com/sp-api/docs/sp-api-endpoints>. Notably,
    many countries are placed into the wrong region. For example, Brazil is
    lumped into North America.
    """

    NA = enum.auto()
    EU = enum.auto()
    FE = enum.auto()


@dataclasses.dataclass(frozen=True)
class Country:
    """A country where Amazon customers can shop."""

    code: str
    marketplace_id: str
    region: Region
    currency_code: str


@dataclasses.dataclass(frozen=True)
class Account:
    """A selling partner account."""

    name: str
    marketplace: Country
    # The `app_id` is the first two digits after "amzn1.sp.solution." of the App
    # ID at https://vendorcentral.amazon.co.uk/sellingpartner/developerconsole
    # or https://vendorcentral.amazon.com/sellingpartner/developerconsole in upper case.
    app_id: str
    refresh_token_id: str


CA: Final = Country(
    code="CA",
    marketplace_id="A2EUQ1WTGCTBG2",
    region=Region.NA,
    currency_code="CAD",
)
MX: Final = Country(
    code="MX",
    marketplace_id="A1AM78C64UM0Y8",
    region=Region.NA,
    currency_code="MXN",
)
_EURO: Final = "EUR"

# global_data_1
# amzn1.sp.solution.5ea21946-fbdf-4187-b645-4e4700fa794f
# North America & the Middle East
APP_5E: Final = "5E"

# S&S_App_04.12.24
# amzn1.sp.solution.7ed903d3-2032-47e1-821f-cac1358c3c03
# Europe
APP_7E: Final = "7E"

ACCOUNTS: Final = (
    Account(
        name="US",
        marketplace=Country(
            code="US",
            marketplace_id="ATVPDKIKX0DER",
            region=Region.NA,
            currency_code="USD",
        ),
        app_id=APP_5E,
        refresh_token_id="US",
    ),
    Account(
        name="Canada",
        marketplace=CA,
        app_id=APP_5E,
        refresh_token_id="CA",
    ),
    Account(
        name="Canada DIL",
        marketplace=CA,
        app_id=APP_5E,
        refresh_token_id="CA_DIL",
    ),
    Account(
        name="Canada Beauty",
        marketplace=CA,
        app_id=APP_5E,
        refresh_token_id="CA_BEAUTY",
    ),
    Account(
        name="Mexico",
        marketplace=MX,
        app_id=APP_5E,
        refresh_token_id="MX",
    ),
    Account(
        name="Mexico DI",
        marketplace=MX,
        app_id=APP_5E,
        refresh_token_id="MX_DI",
    ),
    Account(
        name="Mexico PCA",
        marketplace=MX,
        app_id=APP_5E,
        refresh_token_id="MX_PCA",
    ),
    Account(
        name="Saudi Arabia",
        marketplace=Country(
            code="SA",
            marketplace_id="A17E79C6D8DWNP",
            region=Region.EU,
            currency_code="SAR",
        ),
        app_id=APP_5E,
        refresh_token_id="SA",
    ),
    Account(
        name="UAE",
        marketplace=Country(
            code="AE",
            marketplace_id="A2VIGQ35RCS4UG",
            region=Region.EU,
            currency_code="AED",
        ),
        app_id=APP_5E,
        refresh_token_id="AE",
    ),
    Account(
        name="United Kingdom",
        marketplace=Country(
            code="UK",
            marketplace_id="A1F83G8C2ARO7P",
            region=Region.EU,
            currency_code="GBP",
        ),
        app_id=APP_7E,
        refresh_token_id="UK",
    ),
    Account(
        name="Italy",
        marketplace=Country(
            code="IT",
            marketplace_id="APJ6JRA9NG5V4",
            region=Region.EU,
            currency_code=_EURO,
        ),
        app_id=APP_7E,
        refresh_token_id="IT",
    ),
    Account(
        name="Sweden",
        marketplace=Country(
            code="SE",
            marketplace_id="A2NODRKZP88ZB9",
            region=Region.EU,
            currency_code="SEK",
        ),
        app_id=APP_7E,
        refresh_token_id="SE",
    ),
    Account(
        name="Germany",
        marketplace=Country(
            code="DE",
            marketplace_id="A1PA6795UKMFR9",
            region=Region.EU,
            currency_code=_EURO,
        ),
        app_id=APP_7E,
        refresh_token_id="DE",
    ),
    Account(
        name="France",
        marketplace=Country(
            code="FR",
            marketplace_id="A13V1IB3VIYZZH",
            region=Region.EU,
            currency_code=_EURO,
        ),
        app_id=APP_7E,
        refresh_token_id="FR",
    ),
    Account(
        name="Belgium",
        marketplace=Country(
            code="BE",
            marketplace_id="AMEN7PMS3EDWL",
            region=Region.EU,
            currency_code=_EURO,
        ),
        app_id=APP_7E,
        refresh_token_id="BE",
    ),
    Account(
        name="Spain",
        marketplace=Country(
            code="ES",
            marketplace_id="A1RKKUPIHCS9HS",
            region=Region.EU,
            currency_code=_EURO,
        ),
        app_id=APP_7E,
        refresh_token_id="ES",
    ),
    Account(
        name="Netherlands",
        marketplace=Country(
            code="NL",
            marketplace_id="A1805IZSGTT6HS",
            region=Region.EU,
            currency_code=_EURO,
        ),
        app_id=APP_7E,
        refresh_token_id="NL",
    ),
    Account(
        name="Poland",
        marketplace=Country(
            code="PL",
            marketplace_id="A1C3SOZRARQ6R3",
            region=Region.EU,
            currency_code="PLN",
        ),
        app_id=APP_7E,
        refresh_token_id="PL",
    ),
)


def get_account_by_snake_case_name(snake_case_name: str) -> Account:
    """Gets an account by its snake-case name."""
    for account in ACCOUNTS:
        if utils.to_snake_case(account.name) == snake_case_name:
            return account
    raise ValueError(f"Unknown account snake-case name: {snake_case_name}")
