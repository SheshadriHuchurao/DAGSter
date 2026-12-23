"""This module has the assets of the thirteen Landed Cost Assumptions
workbooks. Each workbook loads into its own table."""

# The combined workbook `America Landed Cost Assumptions.xlsx` feeds only
# `container_quantity`. This module does not read it.

# Canada and Mexico give the product, and Canada the tariff code, only on the
# first row of a group. `_row_number` keeps the order to fill down.

# Rates load as stored fractions, also in `_in_pct`. For example, 25% loads
# as `0.25`.

from typing import Final

from sharkninja.financial_planning.assets import _sftp_workbook

FREIGHT_FINISHED_GOODS_FILE: Final = "Freight for Finished Goods.xlsx"
FREIGHT_NON_FINISHED_GOODS_FILE: Final = "Freight for Non-Finished Goods.xlsx"
ROYALTIES_FILE: Final = "Royalties.xlsx"
KITTING_FILE: Final = "Kitting.xlsx"
OVERHEAD_FILE: Final = "Overhead.xlsx"
OTHERS_FILE: Final = "Other Landed Cost Assumptions.xlsx"
US_GENERAL_TARIFFS_FILE: Final = "US General Tariffs.xlsx"
US_SPECIFIC_TARIFFS_BASE_DUTY_FILE: Final = (
    "US Specific Tariffs + Base duty.xlsx"
)
US_DUTIES_NON_FG_FILE: Final = "US Duties Non-FG.xlsx"
CANADA_SPECIFIC_DUTIES_FILE: Final = "Canada Specific Duties.xlsx"
CANADA_DUTIES_NON_FG_FILE: Final = "Canada Duties Non-FG.xlsx"
MEXICO_SPECIFIC_DUTIES_FILE: Final = "Mexico Specific Duties.xlsx"
MEXICO_DUTIES_NON_FG_FILE: Final = "Mexico Duties Non-FG.xlsx"

SPECS: Final = (
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_freight_finished_goods",
        file_name=FREIGHT_FINISHED_GOODS_FILE,
        sheet_name="Freight for Finished Goods",
        columns=(
            "freight_type",
            "applicable_to",
            "unit",
            "origin",
            "origin_country_code",
            "destination",
            "ship_type",
            "cost_in_usd_unit",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_freight_non_finished_goods",
        file_name=FREIGHT_NON_FINISHED_GOODS_FILE,
        sheet_name="Freight for Non-Finished Goods",
        columns=(
            "freight_type",
            "applicable_to",
            "factory_cost_lower_bound",
            "factory_cost_upper_bound",
            "total_freight_in_usd_unit",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_royalties",
        file_name=ROYALTIES_FILE,
        sheet_name="Royalties",
        columns=(
            "royalty_type",
            "category",
            "subcategory_if_needed",
            "royalty_key",
            "sku_if_needed",
            "royalty_in_usd_unit",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_kitting",
        file_name=KITTING_FILE,
        sheet_name="Kitting",
        columns=(
            "key",
            "kitted_item",
            "line",
            "type",
            "quantity_basis",
            "quantity",
            "sku",
            "notes",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_overhead",
        file_name=OVERHEAD_FILE,
        sheet_name="Overhead",
        columns=(
            "applicable_to",
            "category",
            "cost_in_usd_unit",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_others",
        file_name=OTHERS_FILE,
        sheet_name="Other Landed Cost Assumptions",
        columns=(
            "type",
            "unit",
            "product_type",
            "ship_type",
            "cost_in_usd_unit",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_us_general_tariffs",
        file_name=US_GENERAL_TARIFFS_FILE,
        sheet_name="US General Tariffs",
        columns=(
            "type",
            "origin",
            "origin_country_code",
            "destination",
            "tariff_rate_in_pct",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_us_specific_tariffs_base_duty",
        file_name=US_SPECIFIC_TARIFFS_BASE_DUTY_FILE,
        sheet_name="US Specific Tariffs + Base duty",
        columns=(
            "product",
            "model_family",
            "category",
            "sub_category",
            "us_tariff_code",
            "base_duty",
            "us_tariff_section_232_steel_aluminum_global_imports",
            "us_tariff_section_301_25_pct_l1_3_7_5_pct_l4a_cn_imports",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_us_duties_non_fg",
        file_name=US_DUTIES_NON_FG_FILE,
        sheet_name="US Duties Non-FG",
        columns=(
            "brand_name",
            "sku",
            "item_description",
            "category",
            "subcategory",
            "item_active",
            "master_item",
            "subtype",
            "us_tariff_code",
            "base_duty",
            "us_tariff_section_232_steel_aluminum_global_imports",
            "us_tariff_section_301_25_pct_l_1_3_7_5_pct_l_4a_cn_imports",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_canada_specific_duties",
        file_name=CANADA_SPECIFIC_DUTIES_FILE,
        sheet_name="Canada Specific Duties",
        columns=(
            "product",
            "master_item",
            "category",
            "sub_category",
            "cdn_tariff_code",
            "origin_cn_hk_th_id",
            "origin_vn_my_kr",
            "origin_kh",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
        keeps_row_number=True,
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_canada_duties_non_fg",
        file_name=CANADA_DUTIES_NON_FG_FILE,
        sheet_name="Canada Duties Non-FG",
        columns=(
            "sku",
            "master_item",
            "category",
            "sub_category",
            "cdn_tariff_code",
            "origin_cn_hk_th_id",
            "origin_vn_my_kr",
            "origin_kh",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
        keeps_row_number=True,
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_mexico_specific_duties",
        file_name=MEXICO_SPECIFIC_DUTIES_FILE,
        sheet_name="Mexico Specific Duties",
        columns=(
            "product",
            "model_family",
            "category",
            "sub_category",
            "global_tariff_code",
            "origin_cn_hk_th_kh_id_kr",
            "origin_vn_my",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
        keeps_row_number=True,
    ),
    _sftp_workbook.WorkbookSpec(
        table="landed_cost_mexico_duties_non_fg",
        file_name=MEXICO_DUTIES_NON_FG_FILE,
        sheet_name="Mexico Duties Non-FG",
        columns=(
            "sku",
            "model_family",
            "category",
            "sub_category",
            "global_tariff_code",
            "origin_cn_hk_th_kh_id_kr",
            "origin_vn_my",
            "start_month",
            "start_year",
            "end_month",
            "end_year",
        ),
        # The sheet gives `#N/A` for SKUs without a VN/MY duty rate.
        na_loads_as_null=True,
    ),
)

ASSETS: Final = [
    asset for spec in SPECS for asset in _sftp_workbook.build_assets(spec)
]
