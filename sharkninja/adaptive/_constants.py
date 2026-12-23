"""constants are defined to be used this project"""

import tempfile
from pathlib import Path
from typing import Final

from pendulum import datetime

import dagster
from sharkninja.common import division

ADJ_OPEX_COMPARE_REGION_MONTH_FORECAST: Final = (
    "adj_open_comp_reg_mon_rpt_forecast"
)
ADJ_OPEX_COMPARE_REGION_MONTH_ACTUAL: Final = (
    "adj_open_comp_reg_mon_rpt_actuals"
)

ADAPTIVE: Final = division.DomainName("adaptive")

DOWNLOAD_DIR = Path(str(tempfile.mkdtemp()))
DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

PARTITIONS_DEF: Final = dagster.HourlyPartitionsDefinition(
    start_date=datetime(2025, 2, 1, 0, 0),
    timezone="UTC",
    minute_offset=1,
    end_offset=1,
)
