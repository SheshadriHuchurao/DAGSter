"""Module for merging Dagster definitions from various sources."""

from pathlib import Path

import dagster
from sharkninja.admitad_api import definitions as admitad_api_definitions
from sharkninja.amzn_sp import definitions as amzn_sp_definitions
from sharkninja.apac_supply_chain import (
    definitions as apac_supply_chain_definitions,
)
from sharkninja.bazaarvoice import definitions as bazaarvoice_definitions
from sharkninja.bloomreach import definitions as bloomreach_definitions
from sharkninja.bootstrap_project import definitions as bootstrap_definitions
from sharkninja.carat import definitions as carat_definitions
from sharkninja.carat_spend import definitions as carat_spend_definitions
from sharkninja.circana_s3 import definitions as circana_s3_definitions
from sharkninja.claude_analytics import (
    definitions as claude_analytics_definitions,
)
from sharkninja.commerce_iq import definitions as commerce_iq_definitions
from sharkninja.common import definitions as common_definitions
from sharkninja.creator_iq import definitions as creator_iq_definitions
from sharkninja.dgl import definitions as dgl_definitions
from sharkninja.domo import definitions as domo_definitions
from sharkninja.dtc_pricing import definitions as dtc_pricing_definitions
from sharkninja.dtc_shipment_invoice import (
    definitions as dtc_shipment_definitions,
)
from sharkninja.emea_pos import definitions as emea_pos_definitions
from sharkninja.financial_planning import (
    definitions as financial_planning_definitions,
)
from sharkninja.fivetran import definitions as fivetran_definitions
from sharkninja.frontrow import definitions as frontrow_definitions
from sharkninja.gfk import definitions as gfk_definitions
from sharkninja.hap_allocation import definitions as hap_allocation_definitions
from sharkninja.haus import definitions as haus_definitions
from sharkninja.havas_edge import definitions as havas_edge_spyne_definitions
from sharkninja.havas_spyne import definitions as havas_spyne_definitions
from sharkninja.hootsuite import definitions as hootsuite_definitions
from sharkninja.horizon_media import definitions as horizon_media_definitions
from sharkninja.involved_media import definitions as involved_media_definitions
from sharkninja.kyra import definitions as kyra_definitions
from sharkninja.listrak import definitions as listrak_definitions
from sharkninja.magento import definitions as magento_definitions
from sharkninja.manning_gottlieb_extension import (
    definitions as manning_gottlieb_extension_definitions,
)
from sharkninja.meli_vendor_performance import (
    definitions as meli_vendor_performance_definitions,
)
from sharkninja.meltwater import definitions as meltwater_definitions
from sharkninja.mg_extension import definitions as mg_extension_definitions
from sharkninja.migrated_new_horizon_monthly import (
    definitions as migrated_new_horizon_monthly_definitions,
)
from sharkninja.new_horizons import definitions as nh_definitions
from sharkninja.new_horizons_reverse_etl import (
    definitions as new_horizons_reverse_etl_definitions,
)
from sharkninja.new_horizons_sftp import (
    definitions as new_horizons_sftp_definitions,
)
from sharkninja.northbeam import definitions as northbeam_definitions
from sharkninja.nubimetrics import definitions as nubimetrics_definitions
from sharkninja.omd import definitions as omd_definitions
from sharkninja.omd_export import definitions as omd_export_definitions
from sharkninja.omd_media import definitions as omd_media_definitions
from sharkninja.openai_ads import definitions as openai_ads_definitions
from sharkninja.oracle_atp import definitions as oracle_atp_definitions
from sharkninja.pii_redaction import definitions as pii_redaction_definitions
from sharkninja.plm import definitions as plm_definitions
from sharkninja.quilt import definitions as quilt_definitions
from sharkninja.retailer_pos_returns import (
    definitions as retailer_pos_returns_definitions,
)
from sharkninja.rpac import definitions as rpac_definitions
from sharkninja.scintilla import definitions as scintilla_definitions
from sharkninja.seko import definitions as seko_definitions
from sharkninja.sfcc_inventory_dtc import (
    definitions as sfcc_inventory_dtc_definitions,
)
from sharkninja.sfcc_inventory_emea import (
    definitions as sfcc_inventory_emea_definitions,
)
from sharkninja.sftp_us_east_1 import definitions as sftp_us_east_1_definitions
from sharkninja.share_mover import definitions as share_mover_definitions
from sharkninja.sharepoint_export import (
    definitions as sharepoint_export_definitions,
)
from sharkninja.shipments_returns_refunds_export import (
    definitions as shipments_returns_refunds_export_definitions,
)
from sharkninja.sps import definitions as sps_definitions
from sharkninja.teexma import definitions as teexma_definitions
from sharkninja.third_party_logistics import (
    definitions as third_party_logistics_definitions,
)
from sharkninja.tiktok_ads_export import (
    definitions as tiktok_ads_export_definitions,
)
from sharkninja.tiktok_shop import definitions as tiktok_shop_definitions
from sharkninja.trackit import definitions as trackit_definitions
from sharkninja.tracksuit import definitions as tracksuit_definitions
from sharkninja.usps import definitions as usps_definitions
from sharkninja.vendor_email import definitions as vendor_email_definitions
from sharkninja.verint import definitions as verint_definitions
from sharkninja.zoom import definitions as zoom_definitions
from sharkninja.zoom_contact_center_reports import (
    definitions as zoom_contact_center_definitions,
)

defs = dagster.Definitions.merge(
    common_definitions.defs,
    dtc_shipment_definitions.defs,
    amzn_sp_definitions.defs,
    rpac_definitions.defs,
    nh_definitions.defs,
    zoom_definitions.defs,
    zoom_contact_center_definitions.defs,
    usps_definitions.defs,
    new_horizons_reverse_etl_definitions.defs,
    fivetran_definitions.defs,
    bootstrap_definitions.defs,
    domo_definitions.defs,
    listrak_definitions.defs,
    share_mover_definitions.defs,
    commerce_iq_definitions.defs,
    hootsuite_definitions.defs,
    horizon_media_definitions.defs,
    gfk_definitions.defs,
    dgl_definitions.defs,
    involved_media_definitions.defs,
    sps_definitions.defs,
    magento_definitions.defs,
    migrated_new_horizon_monthly_definitions.defs,
    new_horizons_sftp_definitions.defs,
    bloomreach_definitions.defs,
    plm_definitions.defs,
    retailer_pos_returns_definitions.defs,
    pii_redaction_definitions.defs,
    verint_definitions.defs,
    tiktok_shop_definitions.defs,
    teexma_definitions.defs,
    tiktok_ads_export_definitions.defs,
    third_party_logistics_definitions.defs,
    oracle_atp_definitions.defs,
    omd_export_definitions.defs,
    financial_planning_definitions.defs,
    dtc_pricing_definitions.defs,
    sftp_us_east_1_definitions.defs,
    havas_edge_spyne_definitions.defs,
    havas_spyne_definitions.defs,
    haus_definitions.defs,
    carat_spend_definitions.defs,
    carat_definitions.defs,
    circana_s3_definitions.defs,
    omd_definitions.defs,
    omd_media_definitions.defs,
    manning_gottlieb_extension_definitions.defs,
    sfcc_inventory_dtc_definitions.defs,
    sfcc_inventory_emea_definitions.defs,
    apac_supply_chain_definitions.defs,
    shipments_returns_refunds_export_definitions.defs,
    admitad_api_definitions.defs,
    claude_analytics_definitions.defs,
    emea_pos_definitions.defs,
    sharepoint_export_definitions.defs,
    kyra_definitions.defs,
    frontrow_definitions.defs,
    hap_allocation_definitions.defs,
    trackit_definitions.defs,
    meltwater_definitions.defs,
    meli_vendor_performance_definitions.defs,
    mg_extension_definitions.defs,
    nubimetrics_definitions.defs,
    bazaarvoice_definitions.defs,
    seko_definitions.defs,
    northbeam_definitions.defs,
    openai_ads_definitions.defs,
    scintilla_definitions.defs,
    creator_iq_definitions.defs,
    vendor_email_definitions.defs,
    quilt_definitions.defs,
    tracksuit_definitions.defs,
    dagster.load_from_defs_folder(project_root=Path(__file__).parent.parent),
)
