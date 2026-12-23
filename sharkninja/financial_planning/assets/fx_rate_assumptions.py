"""Assets of the FX Rate Assumptions and Exceptions workbooks. Actuals come
from Oracle SRM.

Blank cells load as NULL. In Exceptions, a blank SKU or Supplier means all.
"""

from typing import Final

from sharkninja.financial_planning.assets import _sftp_workbook

# The sensor loads only files with exactly these names.
ASSUMPTIONS_FILE: Final = "FX Rate Assumptions.xlsx"
EXCEPTIONS_FILE: Final = "FX Rate Exceptions.xlsx"

SPECS: Final = (
    _sftp_workbook.WorkbookSpec(
        table="fx_rate_assumptions",
        file_name=ASSUMPTIONS_FILE,
        sheet_name="Assumptions",
        columns=(
            "rpt_month",
            "rpt_year",
            "purpose",
            "month",
            "planning_fx_rate",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="fx_rate_exceptions",
        file_name=EXCEPTIONS_FILE,
        sheet_name="Exceptions",
        columns=(
            "rpt_month",
            "rpt_year",
            "purpose",
            "supplier",
            "item_category",
            "sku",
            "month",
            "planning_fx_rate_override",
        ),
    ),
)

ASSETS: Final = [
    asset for spec in SPECS for asset in _sftp_workbook.build_assets(spec)
]
