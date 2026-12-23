# Vendor Mail

Vendor reports from one shared mailbox, read through Microsoft Graph, kept untouched in S3 and loaded into Snowflake one delivery at a time.

## Overview

Vendors email reports to `smarketing+<tag>@sharkninja.com`. Three feeds have no alias: their sender and file name route them.

A sensor polls the mailbox. Each file loads, is ignored, or is quarantined. A load and a quarantine each get a run.

Each feed run keeps the attachment in S3, parses it, and replaces that delivery's rows in a table under `DATA_LAKE.VENDOR_EMAIL`.

Every difference between feeds is a field on a `Feed` record. A new feed is a record and a header map, not new code. The record also gives the table.

Every live feed ran end to end on live mail in DEV. Each matches its Replaces tables cell for cell, except where the notes say otherwise.

### Feeds

The routing fields come from the mailbox census of 2026-08-14 to 2026-10-08 and from full listings of the Inbox tree.

Each feed's table is `DATA_LAKE.VENDOR_EMAIL.<FEED_ID>`. Its columns have the names that the replaced Fivetran tables used.

Fivetran split headers at case and digit boundaries (`OnHand Qty Unit` became `on_hand_qty_unit`). The record reads them as sent.

In the table, aliases do not show `smarketing+` or `@sharkninja.com`. "Stale after" is the feed's `max_hours_stale`, its longest normal gap.

"Stopped" means the vendor stopped sending. Such a feed has no freshness check, but it loads any resumed delivery.

| Feed | Job | Vendor | Aliases | Senders | Attachment patterns | Stale after | Replaces |
|------|-----|--------|---------|---------|---------------------|-------------|----------|
| `unis_pickslip` | `vendor_email_unis_pickslip` | UNIS Fontana | `unis`, `unisfontdtcpick` | `wisesys@unisco.com` | `pick slip status report_*.xlsx` | 6 h | `DATA_LAKE.DTC_PICKSLIPS.UNISFONTDTCPICK`, `DATA_LAKE_REPLICATION.SHAREPOINT_3PL.UNIS_PICKSLIP` |
| `motivational_mtn_pickslip_d2c` | `vendor_email_motivational_mtn_pickslip_d2c` | Motivational Chino (142) | `motivchinodtcpick`, `motivmtn` | `reports@mfals.com` | `142_pickslip_report_d2c.xlsx` | 24 h | `DATA_LAKE.DTC_PICKSLIPS.MOTIVCHINODTCPICK` |
| `motivational_msh_pickslip_d2c` | `vendor_email_motivational_msh_pickslip_d2c` | Motivational Southaven (2502) | `motivmsh`, `motivsouthdtcpick` | `reports@mfals.com` | `2502_pickslip_report_d2c.xlsx` | 24 h | `DATA_LAKE.DTC_PICKSLIPS.MOTIVSOUTHDTCPICK` |
| `motivational_mtn_pickslip_b2b` | `vendor_email_motivational_mtn_pickslip_b2b` | Motivational Chino (142) | `retailmtn` | `reports@mfals.com` | `142_pickslip_report_w_cancels_*.xlsx` | 24 h | `DATA_LAKE_REPLICATION.SHAREPOINT_3PL.MOTIVATIONAL_MTN_PICKSLIP` |
| `motivational_msh_pickslip_b2b` | `vendor_email_motivational_msh_pickslip_b2b` | Motivational Southaven (2502) | `retailmsh` | `reports@mfals.com` | `2502_pickslip_report_w_cancels_*.xlsx` | 24 h | `DATA_LAKE_REPLICATION.SHAREPOINT_3PL.MOTIVATIONAL_MSH_PICKSLIP` |
| `gxo_pickslip_d2c` | `vendor_email_gxo_pickslip_d2c` | GXO CCC | `gxodtcpick` | `mao_scireports@manh.com` | `gxo_ccc_dtc_pickslip_status.xlsx` | 4 h | `DATA_LAKE.DTC_PICKSLIPS.GXOEP_1_DTCPICK` |
| `gxo_pickslip_b2b` | `vendor_email_gxo_pickslip_b2b` | GXO CCC | sender-routed | `mao_scireports@manh.com` | `gxo_ccc_pickslip status.csv` | 4 h | `DATA_LAKE_REPLICATION.THIRDPARTYLOGISTICS.GXO_EP_1` |
| `universal_d2c_report` | `vendor_email_universal_d2c_report` | Universal | `universaldtcpick` | `donotreply@universalwarehouses.com` | `uw_sn_d2creport_*.csv` | 4 h | `DATA_LAKE.DTC_PICKSLIPS.UNIVERSALDTCPICK` |
| `universal_pickslip` | `vendor_email_universal_pickslip` | Universal | none (sender) | `donotreply@universalwarehouses.com` | `uw_sn_pickslipreport_*.zip`, members `uw_sn_pickslipreport_*.csv` | 6 h | `DATA_LAKE_REPLICATION.THIRDPARTYLOGISTICS.UNIVERSAL` |
| `barrett_orders_d2c` | `vendor_email_barrett_orders_d2c` | Barrett | `barretdtcorders` | `reports@barrettnotify.us` | `2350 pending orders *.xlsx`, `2350 shipped order summary *.xls` | 6 h | `DATA_LAKE.DTC_PICKSLIPS.BARRETORDERS` |
| `metro_canada_pickslip_d2c` | `vendor_email_metro_canada_pickslip_d2c` | Metro Supply Chain (Canada) | `metrocandtcpick` | `metrobi@metroscg.com` | `sharkninja_ecomm_pickslip-*.csv` | stopped | `DATA_LAKE.DTC_PICKSLIPS.METROCANDTCPICK` |
| `dh_pickslip` | `vendor_email_dh_pickslip` | DHL Mexico | `dhpick` | `mxtransformacion4.processassistant@dhl.com` | `retail_pickslip_report_*.csv` | 24 h | `DATA_LAKE.PICKSLIPS.DHPICK` |
| `great_bear_order_status` | `vendor_email_great_bear_order_status` | Great Bear | `gbpick` | `steve.hamilton@greatbear.co.uk` | `shark order status - draft.csv` | 36 h | `DATA_LAKE.PICKSLIPS.GBPICK` |
| `kn_pickslip` | `vendor_email_kn_pickslip` | Kuehne+Nagel | `knpick` | `sapbi_donotreply@kuehne-nagel.com`, `marcin.kret@kuehne-nagel.com` | `pickslip_pl*.xlsx`, `knpl_sn - pickslip*.xlsx` | 120 h | `DATA_LAKE.PICKSLIPS.KNPICK` |
| `nueville_pickslip` | `vendor_email_nueville_pickslip` | Nueville | `nuevillepick` | `@dsv.com`, `david.laurent@fr.dsv.com` | `neuville pick slip report&*.xls`, `nanteuil pick slip report&*.xls`, `output*.xls`, `nanteuil pick slip report*.csv`, `output*.csv` | 96 h | `DATA_LAKE.PICKSLIPS.NUEVILLE` |
| `tholen_pickslip` | `vendor_email_tholen_pickslip` | Tholen | `tholenpick` | `warehouse.prdp@dsv.com`, `nl.sha.cs.sn.tho.out@dsv.com`, `yolanda.esquinas@dsv.com` | `tholen pick slip report&*.xls`, `pick slip report *.csv` | 96 h | `DATA_LAKE.PICKSLIPS.THOLEN` |
| `moussy_pickslip` | `vendor_email_moussy_pickslip` | Moussy | `moussypick` | `@dsv.com` | `moussy pick slip report&*.xls` | 6 h | `DATA_LAKE.PICKSLIPS.MOUSSY` |
| `dsv_pickslip_b2b` | `vendor_email_dsv_pickslip_b2b` | DSV Ontario | `dsvb2bpickslip` | `warehouse.prdd@dsv.com` | `cashrkon_b2b_pick_list_*.xls` | 12 h | `DATA_LAKE.DSV_EXCELS.B_2_BPICKSLIP` |
| `dsv_pickslip_d2c` | `vendor_email_dsv_pickslip_d2c` | DSV Ontario | `dsvd2cpickslip` | `warehouse.prdd@dsv.com`, `anuj.shah@dsv.com` | `cashrkon_d2c_dropship_pick_list_*.xls`, `shrkon_d2c_dropship_pick_list_*.xlsx` | 96 h | `DATA_LAKE.DSV_EXCELS.D_2_CPICKSLIP` |
| `whistl_pickslip` | `vendor_email_whistl_pickslip` | Whistl | sender-routed | `no-reply@whistl.co.uk` | `b2bpickslipreport_northampton_*.csv`, `b2bpickslipreport_well_*.csv` | 8 h | `DATA_LAKE.PICKSLIPS.WHISTL_PICKSLIP` |
| `dsv_inventory_activity` | `vendor_email_dsv_inventory_activity` | DSV Ontario | `dsvinventoryactivity` | `warehouse.prdd@dsv.com` | `cashrkon_camil*_daily_inventory_activity.csv` | 36 h | `DATA_LAKE.DSV_DATA.ACTIVITY`, `DATA_LAKE.DSV_DATA.INVENTORY` |
| `dsv_ic_adjustment` | `vendor_email_dsv_ic_adjustment` | DSV Ontario | `dsvadjustment` | `warehouse.prdd@dsv.com` | `cashrkon_camil*_daily_ic_adjustment_report.csv` | 36 h | `DATA_LAKE.DSV_DATA.ADJUSTMENT` |
| `dsv_inventory_detail` | `vendor_email_dsv_inventory_detail` | DSV Ontario | `dsvinventorydetail` | `warehouse.prdd@dsv.com` | `cashrkon_wms_inv_rpt_*.csv` | 36 h | `DATA_LAKE.DSV_DATA.INV_DETAIL` |
| `dsv_cycle_count` | `vendor_email_dsv_cycle_count` | DSV Ontario | `dsvdailycycle` | `amar.ramchandani@ca.dsv.com`, `pawanbir.kaur@dsv.com` | `cashrkon_camil*_daily_cycle_count_report*.csv` | 192 h | `DATA_LAKE."dsv_data_cycle"."cycle_count"`, `DATA_LAKE.DSV_DATA.CYCLE` |
| `nfi_607_inventory` | `vendor_email_nfi_607_inventory` | NFI Olive Branch (607) | `nfioliint` | `sci2022@nfiindustries.com` | `report view of wm-shk-inv* inventory by location(607*.xlsx` | 36 h | `DATA_LAKE.THIRD_PARTY_LOGISITICS.INVENTORY_607` |
| `nfi_220_inventory` | `vendor_email_nfi_220_inventory` | NFI Ontario (220) | `nficaint` | `sci2022@nfiindustries.com` | `report view of wm-shk-inv* inventory by location (shrk220*.xlsx` | 36 h | `DATA_LAKE.THIRD_PARTY_LOGISITICS.INVENTORY_220` |
| `nfi_607_cycle_count` | `vendor_email_nfi_607_cycle_count` | NFI Olive Branch (607) | `nfiolicycle`, `nfiontariocycle` | `sci2022@nfiindustries.com` | `report view of wm-shk-inv116 cycle count detail report(607*.xlsx` | 36 h | `DATA_LAKE.THIRD_PARTY_LOGISITICS.CYCLE_COUNT_607` |
| `nfi_607_pickslip` | `vendor_email_nfi_607_pickslip` | NFI Olive Branch (607) | none (sender) | `sci2022@nfiindustries.com`, `soulaymane.bah@nfiindustries.com` | `report view of wm-shk-out110 pickslip report*607*.csv`, `wm-shk-out110_pickslip_report_*.xlsx` | 8 h | `DATA_LAKE.PICKSLIPS.NFI_OLIVE_BRANCH` |
| `mx1_inventory` | `vendor_email_mx1_inventory` | DHL MX1 | `mx1b2binv` | `score-noreply@dhl.com` | `snapshot+inventory*.xlsx` | 36 h | `DATA_LAKE.THIRDPARTYLOGISTICS.MX_1_B_2_BINVENTORY` |
| `mx1_cycle_count` | `vendor_email_mx1_cycle_count` | DHL MX1 | `mx1b2bcycle` | `@dhl.com` (assumed) | `conteos+ciclicos*.xlsx` | stopped | `DATA_LAKE.THIRDPARTYLOGISTICS.CYCLE_COUNT` |
| `delmar_container_report` | `vendor_email_delmar_container_report` | Delmar | `delmarmxlogis` | `@delmarcargo.com` | `*container*report*.xlsx`, `delmar contaner report*.xlsx`, `delmar report*.xlsx` | 216 h | `DATA_LAKE.THIRDPARTYLOGISTICS.DELMARLOGISTICS` |
| `athena_stock` | `vendor_email_athena_stock` | Athena | sender-routed | `no_reply@sharkninja.com` | `real available stock b2c.csv` | 4 h | `DATA_LAKE.EMEA_ATHENA.STOCK_DATA` |
| `motivational_small_parcel_invoice` | `vendor_email_motivational_small_parcel_invoice` | Motivational (QuickBox) | `motivparcel` | `bnissler@quickbox.com`, `gcastaneda@quickbox.com` | `* mfals_shark_ninja_*dpp_invoice_vshare*.xlsx` | 360 h | `DATA_LAKE.SMALL_PARCEL_MOTIV.MFALS` |
| `drayage_bigf` | `vendor_email_drayage_bigf` | BIGF Transport | `drayagefiles` | `noreply@bigftransportllc.com` | `bigf_daily_report_*_evt.csv` | 18 h | `DATA_LAKE.DRAYAGE.BIGF_2` |
| `drayage_carmel` | `vendor_email_drayage_carmel` | Carmel | sender-routed | `ccsadmin@compcareservices.com` | `sharkninjacarmel*.csv` | 8 h | `DATA_LAKE.DRAYAGE.CARMEL_2` |
| `drayage_cf` | `vendor_email_drayage_cf` | NFI (CF/FS) | `drayagefiles` | `trinium@nfiindustries.com` | `sn_pm_daily_report_*_evt.csv` | 8 h | `DATA_LAKE.DRAYAGE.CF_2` |
| `drayage_nfi_cmi` | `vendor_email_drayage_nfi_cmi` | NFI CMI | `drayagefiles` | `trinium@nfiindustries.com` | `sn1183dailyreport_*_evt.csv` | 8 h | `DATA_LAKE.DRAYAGE.NFI_CMI_2` |
| `drayage_nfi_newark` | `vendor_email_drayage_nfi_newark` | NFI Newark | `drayagefiles` | `trinium@nfiindustries.com` | `sn_1202_daily_report_*_evt.csv` | 8 h | `DATA_LAKE.DRAYAGE.NFI_NEWARK_2` |
| `drayage_unis_transportation` | `vendor_email_drayage_unis_transportation` | UNIS Transportation | `drayagefiles` | `no-reply@item.com` | `unis_drayage_*_unis_transportation.csv`, `unis_drayage_*_unistransportation.csv` | 8 h | `DATA_LAKE.DRAYAGE.UNISTRANSPORTATION_2` |
| `drayage_nfi_ontario` | `vendor_email_drayage_nfi_ontario` | NFI Ontario | `drayagefiles` | `antonio.carlosbula@nfiindustries.com`, `anthony.villar@nfiindustries.com` | `sn daily report *_*.csv` | 144 h | `DATA_LAKE.DRAYAGE.NFI_ONTARIO` |
| `xpo_pickslip` | `vendor_email_xpo_pickslip` | XPO | `xpopick` | `powerbi_trs-eu@xpo.com` | `pick slip *.csv` | 120 h | `DATA_LAKE.PICKSLIPS.XPOPICK` |

Notes on particular feeds:

- **UNIS** sends each report to `unis` and `unisfontdtcpick` on one message. The feed has both aliases, so a report loads once.
- **UNIS** mail that reaches only one of its two aliases still loads.
- **UNIS** replaces an email table and a SharePoint copy of the same report. The columns use the email table's names and types.
- **UNIS** has two email-table TEXT columns and three DATE columns that the SharePoint copy holds as timestamps. They are timestamps here.
- **Motivational D2C** arrives on two aliases at once (`motivchinodtcpick` with `motivmtn`, `motivsouthdtcpick` with `motivmsh`).
- **Motivational B2B** arrives on `retailmtn` or `retailmsh` alone. The D2C and B2B reports are different files, so there are four feeds.
- **Motivational** history confirms the split: Fivetran's D2C tables hold only D2C files, and the SharePoint tables only `w_cancels` files.
- **GXO**'s B2B report and **Universal**'s pick slip went only to Fivetran. They are feeds now: see "Feeds moving off Fivetran".
- **Barrett** sends its pending orders (`.xlsx`) and its daily shipped order summary (BIFF `.xls`) to one table.
- **Barrett**'s freshness covers both reports together. Pending orders keep the feed fresh even if the shipped summary stops.
- **DSV** sends Nueville and Moussy from more than one host, so they accept `@dsv.com`.
- **DSV** Nueville also takes one `fr.dsv.com` address, which the domain does not cover.
- **DSV** Tholen and the Ontario lists use whole addresses.
- **DSV** Nueville takes `output*` and `nanteuil pick slip report*.csv` only from `david.laurent@fr.dsv.com`.
- **DSV** Tholen takes `pick slip report *.csv` only from its two CSV senders.
- **DSV** The router quarantines these names from any other address.
- **DSV**'s `xxshr0051` report reaches `nueville_pickslip` under the names `Neuville` and `Nanteuil`. Both load.
- **DSV** Nueville also loads `Output.xls` and `Output (N).xls` from the Nanteuil contact, and his pipe-separated CSV.
- **DSV** The `output*` globs are generic. The feed alias and the sheet name limit what can load.
- **NFI cycle counts:** the 607 and SHRK220 reports come on one message. The SHRK220 one is ignored: site 220 has closed.
- **NFI** sends three more reports twice a day since 2026-11-19, to the bare `smarketing@` address.
- **NFI** The reports are `WM-SHK-REC101`, `WM-SHK-OUT103` and `WM-SHK-INV118`.
- **NFI** No Snowflake table holds them, so they have no feed. The router quarantines them. They need their own ticket.
- **NFI 220** reports carried only a header in every census delivery. The inventory report has done so since 2026-07-21.
- **DSV cycle count** loads the suffixed resends (`... -Sept 30.csv`, `... (2) (1).csv`). They are later counts that the legacy table skipped.
- **DSV** inventory activity also filled `DSV_DATA.INVENTORY` through a second connector. No dbt model reads that table.
- **Delmar** is sent by hand, about twice a week. Its patterns cover every name in the census and in the legacy table.
- **Sender-routed feeds** (`whistl_pickslip`, `athena_stock`, `drayage_carmel`) have no alias. See [Sender-routed feeds](#sender-routed-feeds).
- **Drayage** reports from every carrier share `smarketing+drayagefiles`. The sender and the file name split them.
- **UNIS drayage**'s legacy table stopped on 2026-07-23, when UNIS renamed its files. Both names load here.
- **Whistl**'s legacy table holds one 2025 test file, so a parity check against Fivetran was not possible.
- **GXO B2B**, **Universal pick slip** and **NFI 607 pick slip** went only to Fivetran until now.
- **Their checks:** see [Feeds moving off Fivetran](#feeds-moving-off-fivetran).
- **Metro Canada** and **MX1 cycle count** stopped, so no mail exercised them. Metro's sender and header come from its last two deliveries.
- **Whistl**'s dates were checked on 160 live files (160,071 rows). Every value was ISO, and none was unreadable.
- **XPO** wraps its headers in brackets (`[Shipment Number]`), so its columns are `_<header>_`. Its ISO milliseconds are kept.
- **Athena** also mails each file to the Fivetran connector. The legacy table keeps only the latest file. This table keeps every delivery.
- **MX1** renamed its file and sheet on 2026-09-11. The legacy connector missed the new name, so its table stops on 2026-09-10.
- **Kuehne+Nagel** sends about 150,000 rows per workbook, about daily, with gaps of up to four days.

### Source File Cadence

The census of 2026-08-14 to 2026-10-08 gives each feed's rhythm. Each record's comment holds the p99 gap that sets its "stale after".

- About hourly: `gxo_pickslip_d2c`, `universal_d2c_report`, `athena_stock`, and in Fivetran `gxo_pickslip_b2b` and `universal_pickslip`.
- About every two hours, every day: UNIS, Barrett pending orders, Whistl, the DSV Ontario pick lists, and most drayage reports.
- About every two hours, every day, often empty: Moussy.
- Weekdays only: Nueville (`Output` files and CSV), Tholen (CSV) and the DSV Ontario D2C list (`.xlsx`).
- The weekend gap of these three is about 62 h. The old hosts send empty files or stopped.
- About every two hours, with an overnight gap: the four Motivational feeds and DHL Mexico.
- About every two hours while the warehouse works: XPO. Its gaps can be up to two days.
- Twice a day: Great Bear.
- Every two hours, in Fivetran: `nfi_607_pickslip`.
- Once a day, early UTC: the NFI inventory and cycle count, DSV inventory and MX1 reports.
- About daily, with gaps of up to four days: Kuehne+Nagel.
- By hand: the DSV cycle count (about weekly), Delmar, NFI Ontario drayage, and the Motivational parcel invoice (weekly).
- Verified on: 2026-10-08, from the census. The feed tables are not live in PROD yet.

After go-live, this query shows each feed's arrival days and gaps:

```sql
WITH gaps AS (
    SELECT feed_id, received_at,
           DATEDIFF('minute', LAG(received_at) OVER (
               PARTITION BY feed_id ORDER BY received_at), received_at) / 60 AS gap_hours
    FROM data_lake.vendor_email.manifest
    WHERE received_at >= DATEADD('day', -28, CURRENT_TIMESTAMP())
)
SELECT feed_id, COUNT(*) AS deliveries,
       LISTAGG(DISTINCT DAYNAME(received_at), ' ') AS arrival_days,
       PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY gap_hours) AS p99_gap_hours,
       MAX(gap_hours) AS max_gap_hours
FROM gaps
GROUP BY feed_id
ORDER BY feed_id;
```

### Feeds moving off Fivetran

Three reports went only to their Fivetran connectors' own addresses.

GXO B2B sends an hourly CSV, since 2026-10-26. Universal sends an hourly zip, since 2026-10-15. NFI 607 sends a CSV every 2 hours, seen 2026-10-20.

All 3 go to the bare mailbox, so their sender routes them:

| Feed | Alias | Sender |
|------|------------------|--------|
| `gxo_pickslip_b2b` | none: `smarketing@sharkninja.com`, routed by sender | `mao_scireports@manh.com` |
| `universal_pickslip` | none: `smarketing@sharkninja.com`, routed by sender | `donotreply@universalwarehouses.com` |
| `nfi_607_pickslip` | none: `smarketing@sharkninja.com`, routed by sender | `sci2022@nfiindustries.com`, `soulaymane.bah@nfiindustries.com` |

Fivetran kept only reduced column names, so the headers are assumed. GXO's and Universal's come from their D2C reports.

Check the first deliveries against Fivetran's copy of the same files before the Fivetran connector is switched off.

GXO B2B matched Fivetran's copy on 2026-10-28 (17,969 rows, same totals), so its freshness check is 4 h.

Universal and NFI 607 have no freshness check yet, because `max_hours_stale` is `None`.

Once their deliveries match Fivetran's copy, set 6 h for Universal and 8 h for NFI 607.

### Feeds that stay off this mailbox

These sites closed, so their reports have no feed. The backfill (GDPM-11250, `sql/gdpm-11250/` of the project folder) copies their final history.

| Table | Replaces | Last delivered |
|-------|----------|----------------|
| `NFI_220_PICKSLIP` | `DATA_LAKE.PICKSLIPS.NFI_ONTARIO` | 2026-09-16 |
| `MEMGXO_PICKSLIP_B2B` | `DATA_LAKE_REPLICATION.THIRDPARTYLOGISTICS.MEMB_2_B_MEMGXO` | 2025-02-01 |
| `METRO_RETAIL_PICKSLIP` | `...THIRDPARTYLOGISTICS.METRO_PICKSLIP` | 2026-07-02 |
| none | `...THIRDPARTYLOGISTICS.METRO` | 2026-07-02 |

### Junk and retired columns

Fivetran keeps every header a table ever saw. The table below lists the legacy columns that no live file has.

Those columns are `optional=True`, so the backfill keeps every value and a file without them still loads:

| Feed | Optional columns | Why |
|------|-----------------:|-----|
| `dsv_inventory_activity` | 12 | JUNK: Fivetran read a data row as the header |
| `dsv_ic_adjustment` | 2 | JUNK: Fivetran read a banner line as the header |
| `drayage_nfi_ontario` | 30 | JUNK: hand-edited copies that Fivetran loaded |
| `delmar_container_report` | 17 | old spellings that no live file has |
| `barrett_orders_d2c` | 19 | each of Barrett's two reports has only part of the columns |
| `nueville_pickslip`, `tholen_pickslip`, `moussy_pickslip` | 13, 10, 9 | the 2025 weekly layout's columns |
| `great_bear_order_status`, `kn_pickslip`, `drayage_nfi_cmi`, `xpo_pickslip` | 1 each | one column that the live files no longer have |

A JUNK column has a `JUNK` comment on the table.

An absent optional column is in the `declared_but_absent` metadata of `columns_are_declared`. It does not cause a warning.

### Data Sources

| Pipeline | API Platform | Endpoint | Description |
|----------|-------------|----------|-------------|
| vendor_email | Microsoft Graph | [`GET /users/{id}/mailFolders('inbox')`](https://learn.microsoft.com/en-us/graph/api/mailfolder-get) | Finds the Inbox |
| vendor_email | Microsoft Graph | [`GET .../mailFolders/{id}/childFolders`](https://learn.microsoft.com/en-us/graph/api/mailfolder-list-childfolders) | Finds every folder under the Inbox, at any depth |
| vendor_email | Microsoft Graph | [`GET /users/{id}/messages`](https://learn.microsoft.com/en-us/graph/api/user-list-messages) | Lists messages in those folders, with attachment metadata, for the sensor |
| vendor_email | Microsoft Graph | [`GET /users/{id}/messages/{id}/attachments`](https://learn.microsoft.com/en-us/graph/api/message-list-attachments) | Lists a message's attachments when the listing paged them |
| vendor_email | Microsoft Graph | [`GET /users/{id}/messages`](https://learn.microsoft.com/en-us/graph/api/user-list-messages) | Lists every message received before the cutoff, in any folder, for the cleanup |
| vendor_email | Microsoft Graph | [`GET .../messages/{id}/attachments/{id}`](https://learn.microsoft.com/en-us/graph/api/attachment-get) | Reads an attachment's size, to check a download |
| vendor_email | Microsoft Graph | [`GET .../messages/{id}/attachments/{id}/$value`](https://learn.microsoft.com/en-us/graph/api/attachment-get) | Streams an attachment's raw bytes |
| vendor_email | Microsoft Graph | [`POST /users/{id}/messages/{id}/permanentDelete`](https://learn.microsoft.com/en-us/graph/api/message-permanentdelete) | Permanently deletes an old message. Cleanup only |
| vendor_email | Microsoft identity platform | [`POST /{tenant}/oauth2/v2.0/token`](https://learn.microsoft.com/en-us/entra/identity-platform/v2-oauth2-client-creds-grant-flow) | Gets the app token, at start and on a 401 renewal |

### Not live yet: go-live

- **Sensor:** it is stopped outside PROD, and nothing has run in PROD. Every live feed ran in DEV only, with real ticks and real deliveries.
- **Aliases:** every plus-alias in the census belongs to a feed, except `smarketing+nfiolivecycle` on one staff forward.
- **Census routing:** 13,907 attachments load, 1,269 are ignored, and 14 are quarantined. See [Routing proof](#routing-proof-over-the-census).
- **Quarantine after go-live:** the 14 quarantined files are staff forwards. Such forwards will make `nothing_quarantined` fail.
- **Backfill:** the Fivetran backfill (GDPM-11250) is built and checked in DEV. It has not run in PROD.
- **Backfill DDL:** its create-table scripts come from these records, through `_feeds.create_table_sql`.
- **Start date and cutover:** the first PROD tick lists mail from `SENSOR_START_DATE` (2026-10-26 UTC). The backfill copies rows from before it.
- **Mail retention:** the mailbox keeps about 55 days of mail. If go-live is later, move `SENSOR_START_DATE` and the backfill cutover together.
- **dbt** still reads the Fivetran tables. The source swap is GDPM-11251.
- **dbt and MX1:** MX1's `received_date` is now a date, not an Excel serial. `stg_3pl__inventory_mexico` must read it as a date.
- **Graph access:** the module uses the SEKO app registration. Its `Mail.ReadWrite` role reached this mailbox on 2026-10-08.
- **Access policy:** no application access policy limits that app to particular mailboxes.
- **Pools** are still to be set per deployment. See [Pools](#pools).
- **Cleanup** is live (`CLEANUP_DRY_RUN = False`). Each daily PROD run deletes every message older than 14 days.
- **Infrastructure** outside this repo is in [Deployment prerequisites](#deployment-prerequisites-infrastructure-outside-this-repo).

## Architecture

```mermaid
flowchart LR
    subgraph Mailbox["Mailbox (read only)"]
        sensor["vendor_email_sensor"]
    end
    subgraph Land["Land"]
        raw["feed_id_raw_in_s3 (one per feed)"]
        qraw["vendor_email_quarantine_raw_in_s3"]
    end
    subgraph Load["Load"]
        table["feed_id_table (one per feed)"]
    end
    subgraph Checks["Asset checks"]
        cols["columns_are_declared"]
        cells["cells_are_readable"]
        rowsfit["rows_fit_the_header"]
        xlscut["xls_rows_not_cut"]
        fresh["freshness_check"]
        held["nothing_quarantined"]
    end
    fsensor["vendor_email_freshness_sensor"]
    check["vendor_email_quarantine_content_check"]
    raw --> table
    table --> cols
    table --> cells
    table --> rowsfit
    table --> xlscut
    table --> fresh
    fsensor -. "evaluates" .-> fresh
    qraw --> held
    sensor -. "run request per delivery" .-> raw
    sensor -. "no claimant or 2+" .-> qraw
    qraw --> check
    check -. "names one feed" .-> sensor
```

The feed chain above is one representative. It repeats for each of the 41 feeds in [Feeds](#feeds), each with its own job:

```mermaid
flowchart LR
    S["vendor_email_sensor"] --> J1["vendor_email_unis_pickslip"]
    S --> J2["vendor_email_gxo_pickslip_d2c"]
    S --> JN["... 41 feed jobs in all"]
    S --> Q["vendor_email_quarantine"]
```

```mermaid
flowchart LR
    G["Microsoft Graph mailbox"] -->|"attachment bytes"| R["S3 raw prefix + delivery.json"]
    R -->|"parse to gzipped CSV"| P["S3 parsed prefix"]
    P -->|"BEGIN, DELETE scope, COPY by header name, COMMIT"| T["DATA_LAKE.VENDOR_EMAIL feed table"]
    R -.->|"manifest row"| M["VENDOR_EMAIL manifest"]
    T -.->|"manifest row"| M
```

The load replaces a scope of rows in one transaction:

- **Delivery scope:** the rows with this `_feed_id`, `_received_date`, `_source = 'dagster'` and `_attachment_key`.
- **Day replay scope:** the same, for the keys of the deliveries that the replay listed in S3 and reloads.
- **Other deliveries:** a delivery that a replay did not list keeps its rows. Fivetran-backfilled rows are never in a scope.
- **Steps:** DELETE the scope, COPY each file by header name with FORCE, then COMMIT.
- **Row count:** the COMMIT runs only if the COPYs loaded every parsed row. Otherwise the load rolls back and fails without retries.
- **Lock wait:** the session sets `LOCK_TIMEOUT` to 600 s first. A load behind another's lock fails and retries, not waiting 12 hours.
- **Re-runs:** a re-run of a delivery replaces its rows, so it is idempotent. A resent email is a new delivery with its own rows.
- **Pruning:** the attachment key is a hash. The received date lets the DELETE prune to about one day, so the table needs no cluster key.

## Snowflake Tables

| Table | Written by | Notes |
|-------|-----------|-------|
| `DATA_LAKE.VENDOR_EMAIL.<FEED_ID>` | `<feed_id>_table` | One per feed. The declared columns, then the metadata columns below |
| `DATA_LAKE.VENDOR_EMAIL.MANIFEST` | landing, load, quarantine | One row per delivery. See [Manifest](#manifest) |

The metadata columns of a feed table are `_feed_id`, `_attachment_key`, `_file_name`, `_attachment_name`, `_sheet_name` and `_row_number`.

They continue with `_message_id`, `_sender`, `_received_at`, `_received_date`, `_content_sha256`, `_source` and `_loaded_at`.

`_message_id` is the email's RFC 5322 `Message-ID`. Only the manifest keeps Graph's own message id, as `graph_message_id`.

`_feeds.create_table_sql` creates each table from its record. Each `Column.comment` (`PII: ...`, `JUNK: ...`) becomes a column comment.

### Manifest

- **Statuses:** `LANDED`, `LOADED`, `QUARANTINED`, `FAILED`, and `DISMISSED`, which only an operator sets.
- **LOADED holds:** once a row is `LOADED`, only another load changes it. A re-fetch, refusal or quarantine leaves it `LOADED`.
- **Before LOADED:** the latest write wins, except that a QUARANTINED write leaves a `DISMISSED` row dismissed.
- **Reasons:** a `FAILED` row names the error in `status_reason`.
- **Counts:** a single delivery's load records the rows that Snowflake loaded and deleted. A day replay records only the parsed count.
- **Count rule:** only a `LOADED` write sets counts. A write that leaves a row `LOADED` keeps the counts of that load.
- **Size:** `size_bytes` is set once the file is fetched, so an empty fetched file records 0.
- **Cleanup:** the cleanup does not read the manifest. `moved_to_deleted_items_at` is no longer written.

## Routing

An attachment loads only when exactly one feed claims it. An alias feed claims it when all three tests pass:

- A feed alias is in To or Cc (any letter case).
- The sender is one of the feed's senders: a whole address, or an `@domain` suffix anchored at the `@`.
- The attachment name matches one of the feed's lower-case globs.

Feed order never settles a tie. With a vendor alias present, two or more claimants is a quarantine.

Zero claimants is a quarantine too, unless the attachment is an ignored part or a file beside a report (below).

Mail without a plus-alias is ignored, unless a sender-routed feed takes it (below).

- **Inline report:** an inline attachment that a feed's pattern takes is routed, because a mail client can mark a report inline.
- **Inline part or image:** one that no feed's pattern takes, such as a signature logo, is ignored.
- **Attached message:** an attached message, not a file, is quarantined.
- **Files beside a report:** a feed's `ignored_globs` names non-data files that its vendor sends, such as invoice PDFs.
- **Ignored only from the vendor:** such a file is ignored only from the feed's senders and aliases. A forward of it is quarantined.
- **Validation:** an ignored pattern must not overlap any feed's attachment pattern.

### Sender-routed feeds

Three feeds' reports reach the mailbox with no `smarketing+<tag>` alias. A BCC'd report lists no recipient at all.

A feed with `aliases=()` is sender-routed. It claims a file when the From address is one of its `senders` and the name matches a glob.

- **Precedence:** sender routing applies only to mail with no feed alias. An alias that no feed uses does not stop it.
- **Renamed files:** a file from the sender that no glob takes is quarantined with `<feed_id>: name does not match`.
- **Patterns:** keep the report code and site in the glob, and use `*` for the words around them. Vendors reword and reorder those words.
- **Other rules:** attached messages, images, inline parts and `compauth=fail` follow the alias rules.
- **Validation:** each sender must be a whole address, because the sender is the only gate. Two such feeds must not share a sender and glob.
- **Shared sender:** an alias feed and a sender-routed feed can share a sender. Precedence keeps them apart.
- **Runs:** a sender-routed run has an empty `vendor_email/alias` tag and a NULL `matched_alias` in the manifest.
- **Live ones:** `athena_stock` (`no_reply@sharkninja.com`), `drayage_carmel` (`ccsadmin@compcareservices.com`) and `whistl_pickslip`.
- **To add one:** find the sender and name in the mailbox, write the record with `aliases=()`, and register it in `catalog.py`.

### Sender trust

Whoever sends the mail chooses the alias, sender and file name, so two more rules apply.

The Inbox tree only:

- **Folders:** Outlook rules file vendor mail into Inbox subfolders. Each tick finds the Inbox and every folder under it.
- **Listing:** one `/messages` listing covers those folders, ordered by `lastModifiedDateTime`, so one cursor covers them all.
- **Late mail:** a move changes `lastModifiedDateTime`, so mail moved in late, such as from Junk Email, is still read.
- **Partition:** mail moved in late loads into its received date's partition.
- **Re-listed mail:** a change such as a read lists a message again. Its run key is already spent, so nothing runs twice.
- **Excluded folders:** Junk Email and Deleted Items are not under the Inbox. The client checks each message's folder again.
- **Moves:** requests ask for immutable ids, and run keys use them, so a moved message is still one delivery.

Spoofed senders are quarantined:

- **Verdict:** Exchange writes its `compauth` verdict in the `Authentication-Results` header.
- **Rule:** a message with `compauth=fail` in any such header is quarantined, never loaded.
- **Not required to pass:** vendor platforms often fail DMARC under `p=none`, and Exchange still delivers them as `softpass` or `none`.

Residual risk: mail without a failing verdict, from a vendor domain with no DMARC policy, can still be forged.

Accepting only `compauth=pass` would close that gap. A listing of real vendor mail must show first that their mail passes.

### Routing proof over the census

Every attachment in the census of 2026-08-14 to 2026-10-08 (15,190, Inbox tree), run through `_matching.decide` with the final `FEEDS`:

| Decision | Reason | Attachments |
|----------|--------|------------:|
| load | exactly one feed claims it (all 37 live feeds; no attachment matched two) | 13,907 |
| ignore | an image that no feed's pattern takes (logos, screenshots) | 931 |
| ignore | an inline part that no feed's pattern takes | 302 |
| ignore | no plus-alias, and no sender-routed feed's sender | 21 |
| ignore | a file that `motivational_small_parcel_invoice` sends beside its report (invoice PDFs) | 12 |
| ignore | a file that `drayage_nfi_ontario` sends beside its report (proof-of-delivery PDFs) | 3 |
| quarantine | sender not expected on the alias: staff forwards and hand-edited copies | 13 |
| quarantine | an attached message, not a file (a staff forward) | 1 |

The 21 unaliased attachments are forwarded DSV pick slips, calendar invites, and files from an unrelated sender.

Every quarantined attachment is a SharkNinja person's forward on a feed alias. None is a vendor report that a feed should take.

## Run Keys

The run key is `vm:<feed_id>:<delivery key>`, as in `vm:unis_pickslip:...`.

The delivery key is the first 32 hex characters of a SHA-256 over the message and attachment ids.

The key never uses the file name. Vendors reuse names such as `142_pickslip_report_d2c.xlsx`, so a name key would drop later deliveries.

Dagster drops a run key that already ran. Mail that a listing reads again requests no new run.

## Jobs and Schedules

| Name | Type | Contents | Schedule (UTC) | Cron |
|------|------|----------|----------------|------|
| `vendor_email_sensor` | Sensor | A feed run per delivery, or a quarantine run. Read-only. RUNNING by default in PROD only | hourly | n/a |
| `vendor_email_freshness_sensor` | Sensor | Evaluates each feed table's `freshness_check`. Reads no mail. RUNNING by default in PROD only | hourly | n/a |
| `vendor_email_<feed_id>` | Job | `<feed_id>_raw_in_s3` and `<feed_id>_table`, daily partitions by received date (UTC) | by the sensor | n/a |
| `vendor_email_quarantine` | Job | `vendor_email_quarantine_raw_in_s3`, then `vendor_email_quarantine_content_check` | by the sensor | n/a |
| `vendor_email_mailbox_cleanup` | Job | Permanently deletes all mail older than 14 days, loaded or not. PROD only | by the schedule | n/a |
| `vendor_email_mailbox_cleanup_schedule` | Schedule | Runs the cleanup job. RUNNING by default in PROD only | daily 06:00 | `0 6 * * *` |

### Why the sensors default to STOPPED outside PROD

The repo-wide `env_id.default_sensor_status` also runs sensors in branch deployments. These sensors run by default only in PROD.

A branch deployment has an empty cursor and its own run keys. A running mailbox sensor there would fetch all mail since 2026-10-26 again.

That would copy consumer names and addresses into the branch's S3 prefix and database.

Its Graph requests would also compete with PROD's for Exchange's per-app, per-mailbox limit.

A sensor that someone starts by hand in a branch deployment still lists mail from 2026-10-26.

By default no mail loads outside PROD, so the freshness sensor would only report stale feeds there. It also defaults to STOPPED.

The cleanup op refuses to run outside PROD. Its schedule is stopped there, so that no daily run does nothing.

### Retries

- **Executor:** feed and quarantine jobs run in-process, because each run has at most two short steps.
- **Run retries:** up to 2, with `FROM_FAILURE`, only for run-level failures such as a crashed worker. Only sensor runs get them.
- **Why the tag:** each sensor run has `dagster/retry_on_asset_or_op_failure: false`. The run-retry daemon ignores `allow_retries=False`.
- **Manual replays:** a launched replay gets no run-retry tags, so it is not retried `FROM_FAILURE`. Step retries still apply.
- **Fetch step:** 3 retries, with exponential backoff from 30 s.
- **Table step:** 2 retries, with exponential backoff from 60 s. The single-transaction load makes a retry safe.
- **Content faults:** a fault in the file itself skips step retries. Examples are an oversize file and a file that Graph cannot serve.
- **More content faults:** an HTML export, a wrong format, a damaged file, or a repeated or missing required header.
- **Not content:** a token that Graph will not renew during a run is retried like any transient fault.
- **Records:** a refused fetch is FAILED in a feed's job and QUARANTINED in the quarantine job, with the reason.
- **Last retry:** a transient fault that fails on the last retry is also recorded.
- **Recording faults:** if the manifest write fails, the fault is logged, and the run's own error is raised.

### Partitions and Backfill

Feed assets use `DailyPartitionsDefinition` from 2026-10-26, UTC, with `end_offset=1` so today's partition exists.

The partition is the delivery's received date. The start is a fixed date, so a long outage never skips old mail.

```mermaid
flowchart LR
    S["Sensor request with vendor_email tags"] --> P["Partition = received date"]
    P --> R["raw_in_s3: fetch the tagged attachment"]
    R --> T["table: replace that delivery's rows"]
    N["Launch with no tags"] --> PN["Partition = the chosen day"]
    PN --> RP["raw_in_s3: replay, no mailbox read"]
    RP --> TD["table: replace the listed deliveries from S3"]
```

### Replay recipes

- **Purged mail:** a full relaunch fetches the attachment from Graph again, so it fails once the message is purged.
- **One delivery:** relaunch the feed job for the received date with the original run's `vendor_email/*` tags.
- **One delivery after a purge:** launch only the feed's `_table` asset, with the same tags and date.
- **Why that works:** the table step reads the delivery's S3 record and calls no Graph API.
- **A whole day:** launch the day's partition with no tags. The table step reloads every delivery that it lists in S3.
- **Day replay and new mail:** a delivery that loads during the replay keeps its rows, because the replay deletes only keys it listed.
- **Day replay and a refused file:** the run skips the file and keeps its rows, records it FAILED (or keeps it LOADED), and names it.
- **Day replay result:** the other deliveries load, and the run then fails, naming each skipped one.
- **Day replay failure:** if the load fails, it rolls back. A `LOADED` delivery stays `LOADED`, and the others are recorded FAILED.
- **A quarantined file:** fix the feed record, then relaunch the quarantine run's `vendor_email/*` tags in the feed's job.
- **A quarantined file that needs no fix:** dismiss it with the SQL below, then run `nothing_quarantined` again.
- **After a dismissal:** a re-run quarantine leaves it dismissed. A later load still makes it `LOADED`.

  ```sql
  UPDATE DATA_LAKE.VENDOR_EMAIL.MANIFEST
  SET status = 'DISMISSED', status_reason = '<why, and who>', _updated_at = current_timestamp()
  WHERE attachment_key = '<last part of the quarantine run key>' AND status = 'QUARANTINED';
  ```

## Asset Checks

All checks are non-blocking: the rows land, and the check reports.

| Check | On | Fails when |
|-------|----|-----------|
| `freshness_check` | each feed's table, except a stopped feed's | no delivery has loaded rows for longer than `max_hours_stale` (error) |
| `columns_are_declared` | each feed's table | a file has a header that no declared column takes, so its values do not load (warning) |
| `rows_fit_the_header` | each feed's table | a CSV row had more fields than its header and was skipped (warning). The run log names it |
| `xls_rows_not_cut` | each feed's table | an `.xls` sheet filled its 65,536-row limit, so rows may be missing (warning). The check names the files |
| `cells_are_readable` | each feed's table | a cell of the wrong type loaded as NULL (warning); more than 1% of a column (error) |
| `nothing_quarantined` | quarantine asset | a delivery of the last 14 days is QUARANTINED. Run it alone after a fix |

A missing required header is not a check. It fails the table run, and the delivery is recorded FAILED, so nothing loads as all-NULL.

Every declared column is required, unless its record sets `optional=True`. A feed must keep at least one required column.

### Silent feeds

- **Stamp:** each table materialization records the newest received time of a delivery that loaded rows.
- **Newer stamp kept:** if the previous stamp is newer, it stays, so a late replay of old mail does not change freshness.
- **Zero rows:** a delivery of zero rows does not make a feed fresh. A feed whose reports stay empty, such as NFI 220, goes stale.
- **Evaluation:** `vendor_email_freshness_sensor` evaluates the check. There is no backstop schedule.
- **Before the first delivery:** the check fails, because the table has never been materialized.

## Parsing

- **Dates:** explicit formats only, never inferred per cell. The ISO formats come first, then the feed's day-month order (`day_first`).
- **Date separators:** `/`, `-` or `.`, with an optional time.
- **Wrong order:** a cell that parses only in the other order, such as `13/03/2026` in a month-first feed, is unreadable and counted.
- **Sentinel dates:** a date outside pandas' range (1677 to 2262), such as `9999-12-31`, loads as sent.
- **Fractions:** a fraction of a second is kept to the microsecond, as in XPO's `2026-07-30T15:15:45.407`.
- **Offsets in NTZ:** an ISO cell with an offset or `Z` in a `TIMESTAMP_NTZ` column keeps its wall time, as Snowflake does.
- **Zoned columns:** a naive cell in a `TIMESTAMP_TZ` column is UTC, as Fivetran stored it. An ISO cell keeps its own offset.
- **Zoned output:** the text always names its offset (`+00:00`), so the session time zone cannot shift it.
- **Blank cells:** an empty cell is NULL. A whitespace-only cell stays as sent in a `VARCHAR` column, as Fivetran kept it.
- **Blank rows:** a row of only whitespace does not load, and the rows after it keep their position.
- **Excel dates in text columns:** a date or time cell is ISO 8601 UTC with a `Z`, as Fivetran wrote it (`2025-04-09T00:00:00Z`).
- **Excel times:** a time-only cell is on Excel's day zero (`1899-12-31T08:53:32Z`). Barrett, Delmar and MFALS have such cells.
- **MX1 dates:** Fivetran stored MX1's `received_date` as an Excel serial (`45714.9886921295`). This table has the date.
- **Error cells:** an Excel error such as `#N/A` is unreadable and loads as NULL.
- **Types:** a feed can declare `VARCHAR`, `NUMBER(38,0)`, `FLOAT`, `DATE`, `TIMESTAMP_NTZ` and `TIMESTAMP_TZ`.
- **Whole numbers:** read as decimals, never through a float, so `12345678901234567` keeps every digit.
- **Bad whole numbers:** a fractional value, or one with more than 38 digits, is unreadable.
- **Thousands:** separators are removed only where every group after the first has three digits (`1,234`).
- **Decimal commas:** any other comma, such as in `1,5`, makes the cell unreadable, never a larger number.
- **Empty workbooks:** a sheet with no cells, not even a header, is a delivery of zero rows. DSV's Neuville file often is one.
- **Zero rows:** such a delivery is recorded LOADED with `rows_loaded` 0. It does not count toward freshness.
- **No worksheet:** a workbook that lists no sheet is refused.
- **Long rows:** a CSV row with more fields than its header is skipped and counted. pandas would drop its extra values.
- **Long rows, example:** DSV's comment with unquoted commas would load `75` as the quantity, not `-1056`. Fivetran dropped such rows too.
- **Long rows, reporting:** the run log names each skipped row, the metadata has `skipped_rows`, and `rows_fit_the_header` warns.
- **Every row long:** a file whose every row is too long is refused. It means the layout changed.
- **Short rows:** a row with fewer fields than its header loads, with the missing trailing cells NULL.
- **XLS row limit:** a `.xls` sheet holds 65,536 rows at most, with its header.
- **XLS row limit, cut:** a sheet that fills the limit still loads, but may be cut.
- **XLS row limit, reporting:** the run log warns, the metadata has `xls_row_limit_files`, and `xls_rows_not_cut` warns and names the files.
- **Quotes:** pipe feeds (Tholen, Nueville) have no quote rule. An unclosed `"` would merge the next rows into one field.
- **Trailing delimiters:** blank fields past the header do not make a row long.
- **CSV encoding:** valid UTF-8 is UTF-8. Only a byte that is not valid UTF-8 is read as Windows-1252.
- **Encoding example:** one BIGF file had one cp1252 `ñ` among UTF-8 text. Fivetran stored U+FFFD; this table has `Castañeda`.
- **Undefined bytes:** the five bytes that Windows-1252 leaves undefined become U+FFFD.
- **CSV columns:** only the columns that the feed declares are read, plus blank-header ones. Others are named as undeclared.
- **Zips:** a zip feed opens its attachment in the run, never in the sensor. Each member matching `member_globs` is parsed alone.
- **Zip refusals:** a nested zip, no matching member, or more than 50 members refuses the delivery.
- **Zip compression:** a member that is neither stored nor deflated refuses it too, before it unpacks.
- **Zip caps:** one member may unpack to 256 MiB and all of them to 512 MiB, counted on the bytes written.
- **Zip disk use:** each member is deleted once parsed, and a refused zip leaves none, so a day replay keeps only the gzips.
- **Formats:** `extra_formats` names more formats for one feed. The bytes choose the reader. The delimiter applies only to a CSV.

### Header map

`header_maps.yml` lets a feed read a renamed header. A release changes it. The catalog checks it when the code location loads.

- **Format:** `feed_id`, then `source header: declared column name`. Headers compare as `header_key` reduces them.
- **Rename:** an entry maps the source header onto the declared column. An unknown feed, an undeclared column or a repeated header stops the load.
- **Drop:** an empty column name drops the header. A declared header stays when no other header takes its column.
- **Conflicts:** a mapped header beside the header it replaces fails the file, unless an entry drops that header.
- **NFI 607:** the workbook layout maps `2nd Flag Received Date and Time`, `Appointment Number` and `1st Flag Received Date and Time`.
- **NFI 607, drop:** the map drops its own `shipment_create_date`. The CSV layout, with no flag headers, loads as before.
- **Quotes:** put quotes around a header that has `:` or `#` in it. Also quote a word like `no`, `off` or `007`. YAML reads them as other things.
- **Text only:** every header and column name must be text. A header must not repeat.
- **New entry:** add it to the file. Release it. Then relaunch the held runs.

## Quarantine

### Content check

Routing checks alias and sender (level 1), then the name (level 2).

When the name settles nothing, `vendor_email_quarantine_content_check` checks the content. It is the quarantine job's second step.

- **Resolvable:** the vendor's own authenticated file that no pattern took, or that two patterns took.
- **Never resolvable:** a staff forward, a spoofed sender, an alias that no feed uses, or an attached message.
- **Foreign names:** a name that the routed feed's `foreign_globs` takes is never resolvable either.
- **NFI 220:** the NFI 607 feeds name `*shrk220*` and `*(220*`, the site token. NFI still mails its closed site's reports with the same columns.
- **Sibling feeds:** a sender's alias feeds are candidates too. Their `foreign_globs` only keep the file out of them.
- **Level 3, columns:** a file fits a feed when it parses for it, has no undeclared header, and has at least one row.
- **Whole catalog:** the check fits the file against every feed, so a twin on another alias counts.
- **One fit:** it loads when that feed is a candidate. A file that fits only a feed the mail cannot reach stays held.
- **Header-only files:** never fit. NFI's closed site 220 mails a cycle count of headers alone, with the 607 columns.
- **Level 4, identity column:** when several feeds fit, all must declare the same `identity_column`.
- **Identity proof:** every value in the file must be in one feed's table and in no other's. That feed must be a candidate.
- **Lookback:** the check reads the tables over the last 90 days (`IDENTITY_LOOKBACK_DAYS`).
- **Why 90 days:** older rows can hold another site's values. The NFI CMI table's history holds CF's destinations.
- **Drayage identity:** `final_dest` on the six drayage carriers that share columns. Their destinations never overlap.
- **Customer identity:** `customer` on the GXO and Universal B2B and D2C feeds, which share a sender.
- **Customer values:** B2B rows name retailers, Universal D2C rows say `D2C`, and GXO D2C rows name no customer.
- **Held twins:** MSH and MTN; Moussy, Nueville and Tholen; NFI 607 and 220 inventory. No column or value tells them apart.
- **GXO D2C:** its rows have no customer to compare.
- **Always held:** a renamed file of a twin or of GXO D2C always stays held.
- **Anything else:** stays quarantined: no fit, several fits without identity, or a value that no table or several tables hold.
- **Faults:** an S3 or Snowflake fault fails the step, and its retries run the check again. The file stays quarantined meanwhile.
- **Result:** the check names the feed in its `resolved_feed` metadata.
- **Load:** `vendor_email_sensor` reads the checks after its cursor's `checked` place and requests that feed's run.
- **Provenance:** the feed run has the tag `vendor_email/resolved_by` with the quarantine run.
- **Once only:** the run key is the matched delivery's key, and one sensor requests both. Widening a pattern cannot load the mail twice.
- **Manifest:** the row stays `QUARANTINED` until the feed run fetches the file. Then it is `LANDED`, and `LOADED` or `FAILED` after the load.
- **After a resolve:** widen the feed's pattern so the next file matches by name.
- **New feed:** `test_resolving.py` fits a file made for each feed against all others. It must load nowhere else.

### Held files

- **Landing:** each quarantined attachment lands untouched under the quarantine prefix.
- **Record:** its manifest row has the reason and candidate feeds, from the run tags `vendor_email/quarantine_reason` and `.../candidate_feeds`.
- **Mail:** the mail stays in the mailbox until the cleanup deletes it after 14 days. Fix or dismiss it before then.
- **No name:** an attachment with no usable name is named `unnamed-attachment-<digest>` from its attachment id.
- **Stand-in name:** the stand-in is the same on every tick, and is its run tag, S3 name and manifest name.

## Mailbox Cleanup

- **PROD only:** branch deployments share the mailbox, so the op logs a warning and returns anywhere else.
- **Permanent delete:** the message skips Deleted Items, so it frees mailbox quota at once. S3 keeps every attachment that loaded or was quarantined.
- **Scope:** all mail in any folder received over `min_age_days` ago. It does not depend on the feeds, the manifest or routing.
- **Not loaded is lost:** unloaded mail (quarantined, failed, ignored, staff) is deleted too. S3 keeps only loaded or quarantined files.
- **Age:** messages must be older than `min_age_days` (default 14). A value below 7 fails the run.
- **Dry run:** `CLEANUP_DRY_RUN` is `False`. Set the run config's `dry_run: true` to count what would be deleted, and delete nothing.
- **Listing first:** the op lists every old message before it deletes any, because Graph pages by offset.
- **Gone mail:** a message that Graph reports gone (404) at the delete is counted, not an error.
- **Token renewal:** the Graph token lasts about an hour. On a 401, the client renews it once and repeats the request.
- **Throttling:** a 429, 500, 502, 503 or 504 delete is retried as `Retry-After` asks (at most 300 s), or after 2, 4, 8 and 16 s.
- **Attempts:** at most `DELETE_MAX_ATTEMPTS` (5). After that, the op fails and retries twice, with backoff from 60 s.
- **Permission errors:** a 401 after a renewal names the credentials. A 403 names the app's `Mail.ReadWrite` role.

## S3 Layout

Under the Dagster bucket:

```
<env>/vendor-email/<feed>-raw/<date>/<key>/   untouched attachment + delivery.json
<env>/vendor-email/<feed>/<date>/<key>/       parsed gzipped CSVs, numbered 000-, 001-...
```

`<feed>` is the feed id with hyphens (`unis-pickslip`). `<date>` is the received date, and `<key>` is the delivery key.

The quarantine has its own prefix. A replay reads a record only from its own folder, so a misplaced record is refused.

## Pools

Both are set in deployment settings, and are pending:

| Pool | Limit | Why |
|------|-------|-----|
| `vendor_email_graph` | 4 | Exchange allows about four concurrent requests per app per mailbox |
| `vendor_email_<feed_id>` | 1 | Loads into one feed's table run one at a time. The feed id keeps its underscores: `vendor_email_unis_pickslip` |

## UNIS Parity Queries

Two read-only templates compare this table with the Power Automate copy during the parallel run.

They are `parity_unis_pickslip.sql` (rows per file) and `parity_values_unis_pickslip.sql` (rows that differ on columns dbt reads).

They live with the backfill, outside this repo, in `sql/gdpm-11250/parity/` of the project folder.

## Privacy

Row contents are never logged. Logs have counts, names, keys and metadata only.

Consumer names, addresses, order numbers and parcel tracking numbers are in ten tables. Each such column has a `PII:` comment:

| Table | PII columns |
|-------|-------------|
| `UNIS_PICKSLIP` | `customer`, `ship_to`, `ship_to_city`, `ship_to_state`, `customer_po` |
| `MOTIVATIONAL_MTN_PICKSLIP_D2C`, `..._MSH_...` | `customer`, `ship_to_address_1`, `ship_to_city`, `ship_to_state`, `customer_po`, `tracking_numbers` |
| `GXO_PICKSLIP_D2C` | `customer`, `ship_to_address_1`, `ship_to_city`, `ship_to_state`, `customer_po`, `small_parcel_tracking` |
| `UNIVERSAL_D2C_REPORT` | `customer`, `ship_to_address`, `ship_to_city`, `ship_to_state`, `customer_po`, `tracking_numbers` |
| `BARRETT_ORDERS_D2C` | `ship_to_name`, `ship_to_addr_1`, `ship_to_city`, `ship_to_state`, `ship_to_zip` |
| `BARRETT_ORDERS_D2C` (more) | `po`, `reference`, `barrett_order_id`, `trackingno_pro_` |
| `DSV_PICKSLIP_D2C` | `customer`, `ship_to_address_1`, `ship_to_city`, `ship_to_state`, `customer_po`, `tracking_numbers` |
| `MOTIVATIONAL_SMALL_PARCEL_INVOICE` | `customer_name`, `customer_address`, `customer_address_2`, `customer_city`, `customer_state`, `customer_zip` |
| `MOTIVATIONAL_SMALL_PARCEL_INVOICE` (more) | `order_id`, `po_num`, `reference_num`, `tracking_number` |
| `DSV_INVENTORY_ACTIVITY` | `order_id`, `shipment_id` (D2C order numbers) |
| `METRO_CANADA_PICKSLIP_D2C` | `customer`, `customer_po`, `pro_tracking_` |

Every other table holds B2B or warehouse data, with no column marked PII.

No masking policy or classification tag is attached in code, because no module in this repo manages either.

Until one is attached, each table has the same unmasked exposure as the Fivetran tables it replaces.

### Deployment prerequisites (infrastructure, outside this repo)

| Item | Scope | Proposed setting |
|------|-------|------------------|
| S3 lifecycle rule | `<env>/vendor-email/<feed>-raw/` (untouched attachments), one rule per feed | expire after 365 days, or per the data-retention policy |
| S3 lifecycle rule | `<env>/vendor-email/<feed>/` (parsed CSVs) | expire after 90 days. The raw copy can be parsed again |
| S3 lifecycle rule | `<env>/vendor-email/quarantine/` | expire after 90 days |
| S3 lifecycle rule | `stg/` and `dev/` copies of all of the above | expire after 14 days |
| Snowflake masking policy | the PII columns above | the standard PII policy, or a decision to keep the Fivetran tables' exposure |

Cleanup deletes mail after 14 days, but the S3 copies stay until a lifecycle rule removes them.

Without these rules, each GDPR or CCPA deletion request must be done by hand across every prefix.

## Module Structure

```
vendor_email/
|-- _constants.py        shared names, pools, retry and cleanup settings
|-- _feeds.py            Feed and Column records, validation
|-- _graph.py            Graph reader and mover resources
|-- _loading.py          replace-by-scope load
|-- _manifest.py         manifest table and queries
|-- _matching.py         routing decision
|-- _parsing.py          CSV and Excel parsing
|-- _resolving.py        content check for a quarantined file
|-- _snowflake.py        client staged from the Dagster bucket
|-- _storage.py          delivery, run key and S3 object layout
|-- catalog.py           FEEDS
|-- cleanup.py           daily mailbox cleanup job
|-- definitions.py       jobs, sensors, schedule, checks, resources
|-- header_maps.yml      renamed vendor headers, by feed
|-- sensors.py           one sensor tick
|-- assets/
|   |-- _checks.py       freshness and quarantine checks
|   |-- _factory.py      per-feed raw and table assets, columns, rows and cells checks
|   |-- feeds.py         loads every feed's assets
|   `-- quarantine.py    quarantine asset
|-- records/
|   |-- unis.py                   the unis_pickslip feed record
|   |-- motivational.py           Motivational MTN and MSH, D2C and B2B
|   |-- gxo.py                    GXO CCC D2C
|   |-- universal.py              Universal D2C
|   |-- barrett.py                Barrett D2C orders
|   |-- dhl_mexico.py             DHL Mexico retail pick slips
|   |-- great_bear.py             Great Bear order status
|   |-- kuehne_nagel.py           Kuehne+Nagel Poland pick slips
|   |-- dsv_europe.py             DSV Nueville, Tholen and Moussy pick slips
|   |-- dsv_ontario_pickslips.py  DSV Ontario B2B and D2C pick lists
|   |-- whistl.py                 Whistl UK, sender-routed
|   |-- dsv_inventory.py          DSV Ontario's activity, adjustment, detail, cycle count
|   |-- nfi_inventory.py          NFI 607/220 inventory and cycle count
|   |-- metro.py                  Metro Canada D2C pick slips
|   |-- mx1.py                    DHL MX1 inventory snapshot and cycle count
|   |-- delmar.py                 Delmar container report
|   |-- athena.py                 Athena stock, sender-routed
|   |-- motivational_parcel.py    MFALS small-parcel invoice
|   |-- drayage.py                the seven drayage reports
|   `-- xpo.py                    XPO Europe pick slips
`-- sql/                 manifest, load and cleanup SQL
```

## API Details

### Authentication

- **Credentials:** Microsoft Graph application credentials (tenant, client id and secret), held as deployment settings.
- **Clients:** the sensor and the fetches use a read-only client. Only the cleanup uses the mover client.
- **Shared grant:** both clients come from one app, so any deployment with its settings has its `Mail.ReadWrite` grant.
- **Open item:** separate mover credentials are still a precondition.
- **Renewal:** a 401 on any request, including downloads and deletes, renews the token once and repeats the request.

### Pagination and Limits

- **Pages:** the sensor reads pages of 100 messages, and about 500 messages per tick.
- **Why the cap:** the daemon stops an evaluation after 60 s and writes no cursor. A tick logs a warning past 30 s.
- **Capped listing:** the next tick resumes from the newest change read, with no look-back, until a listing completes.
- **One second:** paging goes past the cap until the start second ends, so a bulk move cannot make a tick skip mail.
- **Page start:** each page starts at the last change read, not at Graph's offset. A change between pages cannot skip a message.
- **One crowded second:** a page inside one second can only use Graph's offset, so the listing reads that second again.
- **Agreement:** the re-reads stop when two in a row list the same message versions.
- **Limit:** a second whose reads never agree within three tries is where the next tick starts.
- **Undetected case:** two agreeing reads can both miss a message that changes hid during both. That is unlikely.
- **Look-back:** after a complete listing, the next starts `SENSOR_LOOKBACK` (15 minutes) before the newest change read.
- **Why a look-back:** mail that a listing skipped is read again. A capped listing resumes with no look-back (above).
- **Why short:** the mailbox gets about 480 messages a day. A long look-back would pass the cap on every tick.
- **Cursor time zone:** a cursor timestamp without an offset, as a hand-set cursor can hold, is UTC.
- **Timeouts:** a request times out after 60 s.
- **Size cap:** an attachment over 256 MiB is refused on download.
- **Truncation:** a download more than 8 KiB short of Graph's size is retried. Graph's stream can end early with no error.
- **Truncation margin:** Graph's size was 340 to 684 bytes over the content on 227 deliveries. A smaller cut than 8 KiB is not caught.

### Rate Limiting

- **Reads:** the inherited SEKO client retries a 429, 500, 502, 503 or 504 GET, up to 5 attempts in all.
- **Read waits:** as `Retry-After` asks, otherwise 1, 2, 4 and 8 s. The last failed response goes back to the caller.
- **Deletes:** a cleanup delete has its own retry policy, under Mailbox Cleanup.

## Operational Notes

- **Load reuse:** the load builds the third-party-logistics module's `replace_files` transaction from its parts.
- **Row check:** the load adds the row-count check before the COMMIT.
- **One bucket name:** `_snowflake.Client.bucket` names the bucket for the stage, uploads, downloads and every logged URI.
- **To onboard a feed:** find its senders, aliases and file names in the mailbox. Add a record under `records/`. Register it in `catalog.py`.
- **To map renamed headers:** when a vendor renames headers, add an entry to `header_maps.yml`.
- **Census tool:** the read-only census asset that listed the mailbox was removed. Git history holds it.
