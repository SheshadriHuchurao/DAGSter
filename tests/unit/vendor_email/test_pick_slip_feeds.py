"""Tests the pick slip and order feeds against live headers and routing
cases from the mailbox, 2026-09-01 to 2026-10-08."""

from typing import Final

import pandas as pd
import pytest

from sharkninja.vendor_email import _feeds, _parsing, catalog
from sharkninja.vendor_email.records import (
    barrett,
    dhl_mexico,
    dsv_europe,
    dsv_ontario_pickslips,
    great_bear,
    gxo,
    kuehne_nagel,
    metro,
    motivational,
    universal,
    whistl,
)
from tests.unit.vendor_email import _helpers

# The header row of 'SharkNinja_Ecomm_Pickslip-2026-06-17T08:40:07.0000000.csv',
# as sent: the mailbox's Archive folder holds the last two deliveries.
_METRO_CANADA_PICKSLIP_D2C_HEADERS: Final = (
    "PICKSLIP",
    "CARRIER",
    "DESCRIPTION",
    "PRO/TRACKING#",
    "CUSTOMER",
    "ITEM",
    "ITEM_DESC",
    "CUSTOMER_PO",
    "ORIGINAL_TOTAL_UNITS",
    "TOTAL_UNITS",
    "TOTAL_VALUE",
    "TRAILER_ID",
    "SHIPMENT_CREATE_DATE",
    "CUSTOMER_SCHEDULED_SHIP_DATE",
    "ORDER_END_DATE",
    "DEPARTURE_TIME",
    "STATUS",
)

# The header row of '142_pickslip_report_d2c.xlsx' and of
# '2502_pickslip_report_d2c.xlsx', identical, 2026-10-08, as sent.
_MOTIVATIONAL_PICKSLIP_D2C_HEADERS: Final = (
    "pickslip",
    "carrier",
    "description",
    "bol",
    "pro",
    "customer",
    "customer_code",
    "item",
    "customer_po",
    "original_total_units",
    "original_total_cartons",
    "original_total_value",
    "total_units",
    "total_cartons",
    "total_pallets",
    "total_value",
    "load_id",
    "trailer_id",
    "shipment_create_date",
    "customer_scheduled_ship_date",
    "order_end_date",
    "routing_received_date",
    "current_appt",
    "original_appt",
    "departure_time",
    "routing_status",
    "status",
    "reason_code",
    "ship_to_address1",
    "ship_to_city",
    "ship_to_state",
    "event_id",
    "tracking_numbers",
)

# The header row of '142_pickslip_report_w_cancels_20261008.xlsx' and of
# '2502_pickslip_report_w_cancels_20261008.xlsx', identical, as sent.
_MOTIVATIONAL_PICKSLIP_B2B_HEADERS: Final = (
    "pickslip",
    "carrier",
    "description",
    "bol",
    "pro",
    "customer",
    "customer_code",
    "item",
    "customer_po",
    "original_total_units",
    "original_total_cartons",
    "original_total_value",
    "total_units",
    "total_cartons",
    "total_pallets",
    "total_value",
    "load_id",
    "trailer_id",
    "shipment_create_date",
    "customer_scheduled_ship_date",
    "order_end_date",
    "routing_received_date",
    "current_appt",
    "original_appt",
    "departure_time",
    "routing_status",
    "status",
    "reason_code",
    "ship_to_address1",
    "ship_to_city",
    "ship_to_state",
    "event_id",
)

# The header row of 'GXO_CCC_DTC_Pickslip_Status.xlsx', 2026-10-08, as sent.
_GXO_PICKSLIP_D2C_HEADERS: Final = (
    "PICKSLIP",
    "CARRIER",
    "BOL#",
    "PRO#",
    "CUSTOMER",
    "ITEM",
    "ITEM_DESC",
    "CUSTOMER_PO",
    "ORIGINAL_TOTAL_UNITS",
    "ORIGINAL_TOTAL_VALUE",
    "ORIGINAL_TOTAL_CARTONS",
    "TOTAL_UNITS",
    "TOTAL_CARTONS",
    "QTY_SHORT",
    "TOTAL_VALUE",
    "LOAD_ID",
    "TRAILER_ID",
    "Small Parcel Tracking",
    "SHIPMENT_CREATE_DATE",
    "CUSTOMER_SCHEDULED_SHIP_DATE",
    "ORDER_END_DATE",
    "ROUTING_RECEIVED_DATE",
    "CURRENT_APPT",
    "ORIGINAL_APPT",
    "DRIVER_ARRIVAL",
    "DEPARTURE_DATE",
    "ROUTING_STATUS",
    "STATUS",
    "REASON_CODE",
    "ship_to_address1",
    "ship_to_city",
    "ship_to_state",
)

# The header row of 'UW_SN_D2CReport_20261008130209.csv', 2026-10-08, as sent.
_UNIVERSAL_D2C_REPORT_HEADERS: Final = (
    "PickSlip",
    "Carrier",
    "Description",
    "BOL_NUM",
    "ProNum",
    "Customer",
    "Customer_PO",
    "Item_Number",
    "Total_Units",
    "Total_Value",
    "Total_Cartons",
    "Original_Total_Value",
    "Original_Total_Cartons",
    "Original_Total_Units",
    "Load_ID",
    "Current_Appt",
    "Original_Appt",
    "Status",
    "Reason_Code",
    "Departure_Time",
    "Tracking_Numbers",
    "Event_ID",
    "Trailer_ID",
    "Shipment_Create_Date",
    "Order_End_Date",
    "Routing_Received_Date",
    "Routing_Status",
    "PickSlipShipDate",
    "Customer_Code",
    "Ship_to_Address",
    "Ship_to_City",
    "Ship_to_State",
)

# The header row of '2350 Pending Orders 12-03-2026-17-44.xlsx', as sent.
_BARRETT_ORDERS_D2C_HEADERS_1: Final = (
    "Cust ID",
    "Facility",
    "Barrett OrderID",
    "Reference",
    "PO",
    "Item",
    "Item Description",
    "Qty Ordered",
    "Entry Date",
    "Req Ship Date",
    "Cancel Date",
    "Carrier",
    "Arrive By",
    "Status",
    "Trading Partner (HPTC11)",
    "Channel (HPTC12)",
    "Ship To Name",
    "Ship To Addr1",
    "Ship To City",
    "Ship To State",
    "Ship To Zip",
    "Comments",
)

# The header row of '2350 Shipped Order Summary 10-08-2026.xls', 2026-10-08, as sent.
_BARRETT_ORDERS_D2C_HEADERS_2: Final = (
    "Facility",
    "Cust ID",
    "Barrett OrderID",
    "Reference",
    "PO",
    "Entry Date",
    "Expected Ship Date",
    "Date Shipped",
    "Trading Partner (HPTC11)",
    "Channel (HPTC12)",
    "Carrier",
    "Delivery Service",
    "Ship Type",
    "Ship Terms",
    "Item",
    "Item Description",
    "Quantity",
    "UOM",
    "Weight",
    "Trackingno / PRO #",
    "CartonID",
    "Dims (LxWxH)",
    "Serial Number",
    "Lot Number",
    "Ship To Name",
    "Ship To Addr1",
    "Ship To City",
    "Ship To State",
    "Ship To Zip",
)

# The header row of 'RETAIL_PICKSLIP_REPORT_10082026_1300.csv', 2026-10-08, as sent.
_DH_PICKSLIP_HEADERS: Final = (
    "CUSTOMER",
    "CUSTOMER_PO",
    "ITEM",
    "ITEM_DESC",
    "ORIGINAL_TOTAL_UNITS",
    "ORIGINAL_TOTAL_CARTONS",
    "ORIGINAL_TOTAL_VALUE",
    "ORDER_END_DATE",
    "SHIP_TO_ADRESS1",
    "SHIP_TO_CITY",
    "SHIP_TO_STATE",
    "BOL#",
    "PICKSLIP",
    "SHIPMENT_CREATE_DATE",
    "CARRIER",
    "TRAILER_ID",
    "PRO#",
    "LOAD_ID",
    "SMALL_PARCEL_TRACKING_NUMBER",
    "CUSTOMER_SCHEDULED_SHIP_DATE",
    "CURRENT_APPT",
    "ORIGINAL_APPT",
    "ROUTING_RECEIVED_DATE",
    "CANCEL_RE",
    "TOTAL_UNITS",
    "TOTAL_CARTONS",
    "QTY_SHORT",
    "TOTAL_VALUE",
    "STATUS",
    "DRIVER_ARRIVAL",
    "DRIVER_EXIT",
    "DEPARTURE_DATE",
    "ROUTING_STATUS",
    "DELIVERY_APPOINTMENT",
    "DELIVERY_DATE_TIME",
    "REASON_CODE",
    "STATUS_ENTREGA",
)

# The header row of 'Shark Order Status - Draft.csv', 2026-10-08, as sent.
_GREAT_BEAR_ORDER_STATUS_HEADERS: Final = (
    "Shipment Number",
    "Carrier",
    "Delivery Note Number",
    "Carrier Reference Number",
    "Customer Name",
    "Item",
    "Item Description",
    "Customer PO",
    "Original Total Units",
    "Original Total Cartons",
    "Original Total Value",
    "Total Units Shipped",
    "Total Cartons Shipped",
    "Total Order Value Shipped",
    "Qty Short Shipped",
    "Booking Reference",
    "Trailer ID",
    "Small Parcel Tracking",
    "Shipment Create Date",
    "Booking Window Start Date",
    "Booking Window End Date",
    "Current Booking/Collection Date",
    "Original Booking/Collection Date",
    "Driver Arrival",
    "Departure Date",
    "Routing Status",
    "Status",
    "Reason Code",
    "Ship To Address",
    "Ship To City",
    "Ship To Country",
    "Appointment Request Date",
    "Delivery Date",
)

# The header row of 'PICKSLIP_PL2026-10-08.xlsx', 2026-10-08, as sent.
_KN_PICKSLIP_HEADERS: Final = (
    "SN SHIPMENT NUMBER ",
    "CARRIER",
    "DELIVRY NOTE NUMBER",
    "CARRIER REFERENCE NUMBER",
    "CUSTOMER NAME",
    "ITEM",
    "ITEM_DESC",
    "CUSTOMER_PO",
    "ORIGINAL_TOTAL_UNITS",
    "ORIGINAL_TOTAL_VALUE",
    "ORIGINAL_TOTAL_CARTONS",
    "TOTAL_UNITS",
    "TOTAL_CARTONS",
    "QTY_SHORT",
    "TOTAL_VALUE",
    "BOOKING REFERENECE",
    "TRAILER_ID",
    "Samll Parcel Tracking ",
    "SHIPMENT_CREATE_DATE",
    "BOOKING WINDOW START DATE ",
    "BOOKING WINDOW END DATE ",
    "Current booking/collection date late delivery date",
    "Original booking/collection date",
    "APPOINTMENT REQUEST DATE ",
    "DRIVER_ARRIVAL",
    "DEPARTURE_DATE",
    "STATUS",
    "Lngdsc Shpsts",
    "REASON_CODE",
    "ship_to_address1",
    "ship_to_city",
    "Ship_to_ country",
    "Delivery Appointment",
    "Actual delivery date",
)

# The header row of DSV's xxshr0051 report (Nueville, Tholen and Moussy alike), 2026-10-08, as sent.
_XXSHR0051_HEADERS: Final = (
    "SHIPMENT NUMBER",
    "CARRIER",
    "DELIVERY NOTE NUMBER",
    "CARRIER REFERENCE NUMBER",
    "CUSTOMER NAME",
    "ITEM",
    "ITEM DESC",
    "CUSTOMER PO",
    "ORIGINAL TOTAL UNITS",
    "ORIGINAL TOTAL VALUE",
    "ORIGINAL TOTAL CARTONS",
    "ORIGINAL TOTAL PALLETS",
    "TOTAL UNITS",
    "TOTAL CARTONS",
    "TOTAL PALLETS",
    "QTY SHORT",
    "TOTAL VALUE",
    "BOOKING REFERENCE",
    "TRAILER ID",
    "SMALL PARCEL TRACKING",
    "SHIPMENT CREATION DATE",
    "BOOKING WINDOW START DATE",
    "BOOKING WINDOW END DATE",
    "CURRENT BOOKING / COLLECTION DATE",
    "ORIGINAL BOOKING / COLLECTION DATE",
    "APPOINTMENT REQUEST DATE",
    "DRIVER ARRIVAL",
    "DEPARTURE DATE",
    "ROUTING STATUS",
    "STATUS",
    "REASON CODE",
    "SHIP TO ADDRESS",
    "SHIP TO CITY",
    "SHIP TO COUNTRY",
)

# The header row of 'CASHRKON_B2B_Pick_List_08102026_15003950.xls', 2026-10-08, as sent.
_DSV_PICKSLIP_B2B_HEADERS: Final = (
    "PICKSLIP",
    "CARRIER",
    "DESCRIPTION",
    "BOL",
    "PRO",
    "CUSTOMER",
    "CUSTOMER_CODE",
    "ITEM",
    "CUSTOMER_PO",
    "ORIGINAL_TOTAL_UNIT",
    "ORIGINAL_TOTAL_CARTONS",
    "ORIGINAL_TOTAL_VALUE",
    "TOTAL_UNITS",
    "TOTAL_CARTONS",
    "TOTAL_PALLETS",
    "TOTAL_VALUE",
    "LOAD_ID",
    "TRAILER_ID",
    "SHIPMENT_CREATE_DATE ",
    "CUSTOMER_SCHEDULED_SHIP_DATE ",
    "ORDER_END_DATE ",
    "ROUTING_RECEIVED_DATE ",
    "CURRENT_APPT ",
    "ORIGINAL_APPT",
    "DEPARTURE_TIME ",
    "ROUTING_STATUS",
    "STATUS",
    "REASON_CODE ",
    "SHIP_TO_ADDRESS1",
    "SHIP_TO_CITY",
    "SHIP_TO_STATE",
)

# The header row of 'CASHRKON_D2C_Dropship_Pick_List_08102026_150114223.xls', 2026-10-08, as sent.
_DSV_PICKSLIP_D2C_HEADERS: Final = (
    "PICKSLIP",
    "CARRIER",
    "DESCRIPTION",
    "BOL",
    "CUSTOMER",
    "CUSTOMER_CODE",
    "ITEM",
    "CUSTOMER_PO",
    "ORIGINAL_TOTAL_UNIT",
    "ORIGINAL_TOTAL_CARTONS",
    "ORIGINAL_TOTAL_VALUE",
    "TOTAL_UNITS",
    "TOTAL_CARTONS",
    "TOTAL_PALLETS",
    "TOTAL_VALUE",
    "LOAD_ID",
    "TRAILER_ID",
    "SHIPMENT_CREATE_DATE ",
    "CUSTOMER_SCHEDULED_SHIP_DATE ",
    "ORDER_END_DATE ",
    "DEPARTURE_TIME ",
    "STATUS",
    "SHIP_TO_ADDRESS1",
    "SHIP_TO_CITY",
    "SHIP_TO_STATE",
    "TRACKING_NUMBERS",
)

# The header row of 'b2bPickslipReport_WELL_2026-10-08_20.csv', 2026-10-08, as sent.
_WHISTL_PICKSLIP_HEADERS: Final = (
    "SN_SHIPMENT_NUMBER",
    "CARRIER",
    "DELIVERY_NOTE_NUMBER",
    "CARRIER_REFERENCE_NUMBER",
    "CUSTOMER_NAME",
    "ITEM",
    "ITEM_DESC",
    "CUSTOMER_PO",
    "ORIGINAL_TOTAL_UNITS",
    "ORIGINAL_TOTAL_VALUE",
    "ORIGINAL_TOTAL_CARTONS",
    "TOTAL_UNITS",
    "TOTAL_CARTONS",
    "QTY_SHORT",
    "TOTAL_VALUE",
    "BOOKING_REFERENCE",
    "TRAILER_ID",
    "SMALL_PARCEL_TRACKING",
    "SHIPMENT_CREATE_DATE",
    "BOOKING_WINDOW_START_DATE",
    "BOOKING_WINDOW_END_DATE",
    "CURRENT_BOOKING_COLLECTION_DATE",
    "ORIGINAL_BOOKING_COLLECTION_DATE",
    "APPOINTMENT_REQUEST_DATE",
    "DRIVER_ARRIVAL",
    "DEPARTURE_DATE",
    "ROUTING_STATUS",
    "STATUS",
    "REASON_CODE",
    "SHIP_TO_ADDRESS1",
    "SHIP_TO_CITY",
    "SHIP_TO_COUNTRY",
)

# Every onboarded feed with each live header row it must read. Barrett
# is listed twice: its two report layouts share one feed.
LIVE_HEADERS: Final = (
    (metro.CANADA_D2C, _METRO_CANADA_PICKSLIP_D2C_HEADERS),
    (motivational.MTN_D2C, _MOTIVATIONAL_PICKSLIP_D2C_HEADERS),
    (motivational.MSH_D2C, _MOTIVATIONAL_PICKSLIP_D2C_HEADERS),
    (motivational.MTN_B2B, _MOTIVATIONAL_PICKSLIP_B2B_HEADERS),
    (motivational.MSH_B2B, _MOTIVATIONAL_PICKSLIP_B2B_HEADERS),
    (gxo.D2C, _GXO_PICKSLIP_D2C_HEADERS),
    (universal.D2C, _UNIVERSAL_D2C_REPORT_HEADERS),
    (barrett.D2C, _BARRETT_ORDERS_D2C_HEADERS_1),
    (barrett.D2C, _BARRETT_ORDERS_D2C_HEADERS_2),
    (dhl_mexico.FEED, _DH_PICKSLIP_HEADERS),
    (great_bear.FEED, _GREAT_BEAR_ORDER_STATUS_HEADERS),
    (kuehne_nagel.FEED, _KN_PICKSLIP_HEADERS),
    (dsv_europe.NUEVILLE, _XXSHR0051_HEADERS),
    (dsv_europe.THOLEN, _XXSHR0051_HEADERS),
    (dsv_europe.MOUSSY, _XXSHR0051_HEADERS),
    (dsv_ontario_pickslips.B2B, _DSV_PICKSLIP_B2B_HEADERS),
    (dsv_ontario_pickslips.D2C, _DSV_PICKSLIP_D2C_HEADERS),
    (whistl.FEED, _WHISTL_PICKSLIP_HEADERS),
    # Each report has the same columns as its sibling D2C report, so the
    # two feeds share one header fixture.
    (gxo.B2B, _GXO_PICKSLIP_D2C_HEADERS),
    (universal.PICKSLIP, _UNIVERSAL_D2C_REPORT_HEADERS),
)

# The Fivetran name that dbt reads, by feed, for each header Fivetran split.
_FIVETRAN_NAMES: Final = {
    "metro_canada_pickslip_d2c": {},
    "motivational_mtn_pickslip_d2c": {"ship_to_address_1": "ship_to_address1"},
    "motivational_msh_pickslip_d2c": {"ship_to_address_1": "ship_to_address1"},
    "motivational_mtn_pickslip_b2b": {"ship_to_address_1": "ship_to_address1"},
    "motivational_msh_pickslip_b2b": {"ship_to_address_1": "ship_to_address1"},
    "gxo_pickslip_d2c": {"ship_to_address_1": "ship_to_address1"},
    "gxo_pickslip_b2b": {"ship_to_address_1": "ship_to_address1"},
    "universal_d2c_report": {
        "pick_slip": "pickslip",
        "pick_slip_ship_date": "pickslipshipdate",
        "pro_num": "pronum",
    },
    "universal_pickslip": {
        "pick_slip": "pickslip",
        "pick_slip_ship_date": "pickslipshipdate",
        "pro_num": "pronum",
    },
    "barrett_orders_d2c": {
        "ship_to_addr_1": "ship_to_addr1",
        "carton_id": "cartonid",
        "barrett_order_id": "barrett_orderid",
        "dims_lx_wx_h_": "dims_lxwxh_",
        "channel_hptc_12_": "channel_hptc12_",
        "trading_partner_hptc_11_": "trading_partner_hptc11_",
    },
    "dh_pickslip": {"ship_to_adress_1": "ship_to_adress1"},
    "great_bear_order_status": {},
    "kn_pickslip": {"ship_to_address_1": "ship_to_address1"},
    "nueville_pickslip": {},
    "tholen_pickslip": {},
    "moussy_pickslip": {},
    "dsv_pickslip_b2b": {"ship_to_address_1": "ship_to_address1"},
    "dsv_pickslip_d2c": {"ship_to_address_1": "ship_to_address1"},
    "whistl_pickslip": {"ship_to_address_1": "ship_to_address1"},
}

# (feed, sender, recipients, file name) as the mailbox listing saw them.
_DELIVERIES: Final = (
    (
        metro.CANADA_D2C,
        "metrobi@metroscg.com",
        (
            "3plreports@sharkninja.com",
            "smarketing+metrocandtcpick@sharkninja.com",
        ),
        "SharkNinja_Ecomm_Pickslip-2026-06-17T08:40:07.0000000\u200b.csv",
    ),
    (
        motivational.MTN_D2C,
        "reports@mfals.com",
        (
            "smarketing+motivchinodtcpick@sharkninja.com",
            "smarketing+motivmtn@sharkninja.com",
        ),
        "142_pickslip_report_d2c.xlsx",
    ),
    (
        motivational.MSH_D2C,
        "reports@mfals.com",
        (
            "smarketing+motivmsh@sharkninja.com",
            "smarketing+motivsouthdtcpick@sharkninja.com",
        ),
        "2502_pickslip_report_d2c.xlsx",
    ),
    (
        motivational.MTN_B2B,
        "reports@mfals.com",
        ("smarketing+retailmtn@sharkninja.com",),
        "142_pickslip_report_w_cancels_20261008.xlsx",
    ),
    (
        motivational.MSH_B2B,
        "reports@mfals.com",
        ("smarketing+retailmsh@sharkninja.com",),
        "2502_pickslip_report_w_cancels_20261008.xlsx",
    ),
    (
        gxo.D2C,
        "mao_scireports@manh.com",
        ("smarketing+gxodtcpick@sharkninja.com",),
        "GXO_CCC_DTC_Pickslip_Status.xlsx",
    ),
    (
        universal.D2C,
        "donotreply@universalwarehouses.com",
        ("smarketing+universaldtcpick@sharkninja.com",),
        "UW_SN_D2CReport_20261008130209.csv",
    ),
    (
        barrett.D2C,
        "reports@barrettnotify.us",
        ("smarketing+barretdtcorders@sharkninja.com",),
        "2350 Pending Orders 10-08-2026-15-16.xlsx",
    ),
    (
        barrett.D2C,
        "reports@barrettnotify.us",
        ("smarketing+barretdtcorders@sharkninja.com",),
        "2350 Shipped Order Summary 10-08-2026.xls",
    ),
    (
        dhl_mexico.FEED,
        "mxtransformacion4.processassistant@dhl.com",
        ("smarketing+dhpick@sharkninja.com",),
        "RETAIL_PICKSLIP_REPORT_10082026_1300.csv",
    ),
    (
        great_bear.FEED,
        "steve.hamilton@greatbear.co.uk",
        ("smarketing+gbpick@sharkninja.com",),
        "Shark Order Status - Draft.csv",
    ),
    (
        kuehne_nagel.FEED,
        "sapbi_donotreply@kuehne-nagel.com",
        ("smarketing+knpick@sharkninja.com",),
        "PICKSLIP_PL2026-10-08.xlsx",
    ),
    (
        kuehne_nagel.FEED,
        "marcin.kret@kuehne-nagel.com",
        ("smarketing+knpick@sharkninja.com",),
        "KNPL_SN - PICKSLIP v.1.0 (7)_part_1 3.xlsx",
    ),
    (
        dsv_europe.NUEVILLE,
        "warehouse.cprdem02@dsv.com",
        ("smarketing+nuevillepick@sharkninja.com",),
        "Nanteuil Pick Slip Report&08102026&220055575.xls",
    ),
    (
        dsv_europe.NUEVILLE,
        "warehouse@dsv.com",
        ("smarketing+nuevillepick@sharkninja.com",),
        "Neuville Pick Slip Report&08102026&220032503.xls",
    ),
    (
        dsv_europe.NUEVILLE,
        "warehouse.ctstem02@dsv.com",
        ("smarketing+nuevillepick@sharkninja.com",),
        "Nanteuil Pick Slip Report&08102026&220056888.xls",
    ),
    (
        dsv_europe.NUEVILLE,
        "warehouse.cpprem02@dsv.com",
        ("smarketing+nuevillepick@sharkninja.com",),
        "Nanteuil Pick Slip Report&08102026&22002121.xls",
    ),
    (
        dsv_europe.NUEVILLE,
        "david.laurent@fr.dsv.com",
        ("smarketing+nuevillepick@sharkninja.com",),
        "Nanteuil Pick Slip Report&10122026&220057001.xls",
    ),
    (
        dsv_europe.NUEVILLE,
        "warehouse@dsv.com",
        ("smarketing+nuevillepick@sharkninja.com",),
        "Nanteuil Pick Slip Report&14092026&180055342.xls",
    ),
    (
        dsv_europe.NUEVILLE,
        "david.laurent@fr.dsv.com",
        ("smarketing+nuevillepick@sharkninja.com",),
        "Output.xls",
    ),
    (
        dsv_europe.NUEVILLE,
        "david.laurent@fr.dsv.com",
        ("smarketing+nuevillepick@sharkninja.com",),
        "Output (2).xls",
    ),
    (
        dsv_europe.NUEVILLE,
        "david.laurent@fr.dsv.com",
        ("smarketing+nuevillepick@sharkninja.com",),
        "Nanteuil Pick Slip Report 14-12-2026.csv",
    ),
    (
        dsv_europe.THOLEN,
        "warehouse.prdp@dsv.com",
        ("smarketing+tholenpick@sharkninja.com",),
        "Tholen Pick Slip Report&08102026&220211709.xls",
    ),
    (
        dsv_europe.THOLEN,
        "nl.sha.cs.sn.tho.out@dsv.com",
        ("smarketing+tholenpick@sharkninja.com",),
        "Pick Slip Report 0912-0912 0930.csv",
    ),
    (
        dsv_europe.THOLEN,
        "yolanda.esquinas@dsv.com",
        ("smarketing+tholenpick@sharkninja.com",),
        "Pick Slip Report 0112-0812 1600.csv",
    ),
    (
        dsv_europe.MOUSSY,
        "warehouse@dsv.com",
        ("smarketing+moussypick@sharkninja.com",),
        "Moussy Pick Slip Report&08102026&220051129.xls",
    ),
    (
        dsv_europe.MOUSSY,
        "warehouse.cpprem02@dsv.com",
        ("smarketing+moussypick@sharkninja.com",),
        "Moussy Pick Slip Report&08102026&220044124.xls",
    ),
    (
        dsv_europe.MOUSSY,
        "warehouse.ctstem02@dsv.com",
        ("smarketing+moussypick@sharkninja.com",),
        "Moussy Pick Slip Report&08102026&220038377.xls",
    ),
    (
        dsv_ontario_pickslips.B2B,
        "warehouse.prdd@dsv.com",
        ("smarketing+dsvb2bpickslip@sharkninja.com",),
        "CASHRKON_B2B_Pick_List_08102026_15003950.xls",
    ),
    (
        dsv_ontario_pickslips.D2C,
        "warehouse.prdd@dsv.com",
        ("smarketing+dsvd2cpickslip@sharkninja.com",),
        "CASHRKON_D2C_Dropship_Pick_List_08102026_150114223.xls",
    ),
    (
        dsv_ontario_pickslips.D2C,
        "anuj.shah@dsv.com",
        ("smarketing+dsvd2cpickslip@sharkninja.com",),
        "SHRKON_D2C_DROPSHIP_PICK_LIST_09122026_1630.xlsx",
    ),
    (
        whistl.FEED,
        "no-reply@whistl.co.uk",
        (),
        "b2bPickslipReport_WELL_2026-10-08_20.csv",
    ),
    (
        whistl.FEED,
        "no-reply@whistl.co.uk",
        (),
        "b2bPickslipReport_Northampton_2026-10-08_20.csv",
    ),
)


@pytest.mark.parametrize(
    ("feed", "sender", "recipients", "name"),
    _DELIVERIES,
    ids=[f"{d[0].feed_id}-{d[1]}" for d in _DELIVERIES],
)
def test_every_census_delivery_loads_once(
    feed: _feeds.Feed, sender: str, recipients: tuple[str, ...], name: str
) -> None:
    """Each sender, alias set and file name in the census loads into
    exactly this feed."""
    decision = _helpers.decide(sender, recipients, name)
    mapped = next(f for f in catalog.FEEDS if f.feed_id == feed.feed_id)
    # The catalog's feed also carries `header_maps.yml`.
    assert (decision.action, decision.feed) == ("load", mapped)


@pytest.mark.parametrize(
    ("feed", "sender", "recipients", "name"),
    _DELIVERIES,
    ids=[f"{d[0].feed_id}-{d[1]}" for d in _DELIVERIES],
)
def test_a_renamed_report_is_quarantined(
    feed: _feeds.Feed, sender: str, recipients: tuple[str, ...], name: str
) -> None:
    """A renamed report goes to quarantine instead of being lost. A
    sender-routed feed also names the pattern that failed."""
    del name
    decision = _helpers.decide(sender, recipients, "renamed report.csv")
    assert decision.action == "quarantine"
    if not feed.aliases:
        assert decision.reason == f"{feed.feed_id}: name does not match"


def test_naive_zoned_cells_load_as_utc() -> None:
    """TIMESTAMP_TZ columns keep the Fivetran type. Naive values are UTC,
    as Fivetran stored every recent row."""
    zoned = [
        (feed, column)
        for feed, _ in LIVE_HEADERS
        for column in feed.columns
        if column.sql_type == "TIMESTAMP_TZ"
    ]
    for feed, column in zoned:
        loaded, unreadable = _parsing.coerce(
            pd.Series(["2026-10-08 19:06:00.123456", "2026-10-08"]),
            column.sql_type,
            feed.day_first,
        )
        assert unreadable == 0
        assert list(loaded) == [
            "2026-10-08T19:06:00.123456+00:00",
            "2026-10-08T00:00:00.000000+00:00",
        ]


def test_split_headers_keep_their_fivetran_names() -> None:
    """Each column keeps the Fivetran name that dbt reads. The column reads
    the header as sent."""
    renamed = {
        feed.feed_id: {
            c.name: c.header for c in feed.columns if c.header != c.name
        }
        for feed, _ in LIVE_HEADERS
    }
    assert renamed == _FIVETRAN_NAMES


def test_either_motivational_d2c_alias_alone_still_loads() -> None:
    """The connector alias and the site alias are both Motivational's."""
    for feed in (motivational.MTN_D2C, motivational.MSH_D2C):
        for alias in feed.aliases:
            decision = _helpers.decide(
                "reports@mfals.com", (alias,), _first_name(feed)
            )
            assert (decision.feed, decision.alias) == (feed, alias)


def test_barretts_two_reports_share_the_table() -> None:
    """The pending and shipped layouts share the table. A column that
    only one layout has is optional."""
    pending = {_feeds.header_key(h) for h in _BARRETT_ORDERS_D2C_HEADERS_1}
    shipped = {_feeds.header_key(h) for h in _BARRETT_ORDERS_D2C_HEADERS_2}
    for column in barrett.D2C.columns:
        both = column.header in pending and column.header in shipped
        assert column.optional is not both, column.name


def test_barretts_declared_columns_are_all_sent() -> None:
    """A Barrett report sends every declared column, so none is dead."""
    pending = {_feeds.header_key(h) for h in _BARRETT_ORDERS_D2C_HEADERS_1}
    shipped = {_feeds.header_key(h) for h in _BARRETT_ORDERS_D2C_HEADERS_2}
    assert {c.header for c in barrett.D2C.columns} <= pending | shipped


@pytest.mark.parametrize(
    "logo", ["dhlgroup.png", "logoshark.png", "controltower.png"]
)
def test_dhls_logos_are_ignored(logo: str) -> None:
    """DHL's three logos are not inline, but they are images that no
    pattern takes. Routing does not load or quarantine them."""
    decision = _helpers.decide(
        "mxtransformacion4.processassistant@dhl.com",
        ("smarketing+dhpick@sharkninja.com",),
        logo,
        content_type="image/png",
    )
    assert decision.action == "ignore"


@pytest.mark.parametrize(
    "feed",
    [feed for feed, _ in LIVE_HEADERS if "@dsv.com" in feed.senders],
    ids=lambda feed: feed.feed_id,
)
def test_any_dsv_address_loads_and_lookalikes_do_not(
    feed: _feeds.Feed,
) -> None:
    """DSV sends from several hosts of its own domain. The domain is the
    gate, and a lookalike domain fails it."""
    for sender, action in (
        ("warehouse.newhost01@dsv.com", "load"),
        ("warehouse@dsv.com.example", "quarantine"),
        ("warehouse@notdsv.com", "quarantine"),
    ):
        decision = _helpers.decide(sender, feed.aliases, _first_name(feed))
        assert decision.action == action, sender


@pytest.mark.parametrize(
    "feed",
    (dsv_europe.THOLEN, dsv_ontario_pickslips.B2B, dsv_ontario_pickslips.D2C),
    ids=lambda feed: feed.feed_id,
)
def test_a_single_address_dsv_feed_refuses_other_dsv_hosts(
    feed: _feeds.Feed,
) -> None:
    """Tholen and DSV Ontario name whole addresses only."""
    decision = _helpers.decide(
        "warehouse.newhost01@dsv.com", feed.aliases, _first_name(feed)
    )
    assert decision.action == "quarantine"


def test_a_hand_forwarded_tholen_copy_is_ignored() -> None:
    """A forwarded copy is an attached message through a pphosted.com
    relay, with no alias. It is not a delivery."""
    decision = _helpers.decide(
        "mailer-daemon@mx0b-00301701.pphosted.com",
        (),
        "FW: Tholen Pick Slip Report&08102026&220211709",
        odata_type="#microsoft.graph.itemAttachment",
        content_type="message/rfc822",
    )
    assert decision.action == "ignore"


def test_whistls_shipment_number_keeps_a_letter() -> None:
    """Each Wellingborough file carries a `C` shipment number, which a
    number column would load as NULL with a warning every time."""
    values, bad = _parsing.coerce(
        pd.Series(["5012345", "C"]),
        next(
            c.sql_type
            for c in whistl.FEED.columns
            if c.name == "sn_shipment_number"
        ),
        whistl.FEED.day_first,
    )
    assert (values.tolist(), bad) == (["5012345", "C"], 0)


def test_whistls_iso_dates_load_and_a_numeric_one_is_day_first() -> None:
    """Every Whistl date in 160 live files was ISO. A numeric UK date,
    `13/09/2026`, reads as the same day."""
    values, bad = _parsing.coerce(
        pd.Series(["2026-09-13 09:30:48", "13/09/2026 09:30:48"]),
        "TIMESTAMP_NTZ",
        whistl.FEED.day_first,
    )
    assert (values.tolist(), bad) == (
        ["2026-09-13 09:30:48.000000"] * 2,
        0,
    )


def _first_name(feed: _feeds.Feed) -> str:
    """A real file name the feed received."""
    return next(d[3] for d in _DELIVERIES if d[0] == feed)
