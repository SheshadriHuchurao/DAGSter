"""The module's definitions with the shared resources that the root
definitions add, so the tests do not import every other module."""

from typing import Final

import dagster
from sharkninja.common import definitions as common_definitions
from sharkninja.vendor_email import definitions as vendor_email_definitions

DEFS: Final = dagster.Definitions.merge(
    common_definitions.defs, vendor_email_definitions.defs
)
