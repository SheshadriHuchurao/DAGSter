"""In this package is one sub-package per migrated 3PL family.

Each family exposes a `Definitions`, merged by
`third_party_logistics.definitions`.
"""

from typing import Final

import dagster
from sharkninja.third_party_logistics.families.metro import (
    definitions as metro_definitions,
)
from sharkninja.third_party_logistics.families.motivational import (
    definitions as motivational_definitions,
)
from sharkninja.third_party_logistics.families.universal import (
    definitions as universal_definitions,
)

FAMILY_DEFINITIONS: Final[tuple[dagster.Definitions, ...]] = (
    motivational_definitions.defs,
    metro_definitions.defs,
    universal_definitions.defs,
)
