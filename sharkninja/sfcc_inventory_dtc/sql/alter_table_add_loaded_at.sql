-- One-time migration: add the `_LOADED_AT` audit column to the three
-- existing SFCC DTC inventory tables and bring them in line with the
-- new-table schema in `sharkninja/sfcc_inventory_common/inventory_loader.py`
-- (`_LOADED_AT TIMESTAMP_TZ NOT NULL`).
--
-- Run this script once per environment (DEV, STG, PROD) BEFORE deploying
-- the code change so the next hourly truncate-and-load can write the new
-- column.
--
-- For each table the script:
--   1. Adds `_LOADED_AT` as nullable so the ALTER is safe regardless of
--      current row state.
--   2. Backfills existing rows with `CURRENT_TIMESTAMP()`.
--   3. Promotes the column to `NOT NULL` so the schema matches new
--      environments and the repo audit-column rule is enforced.
--
-- All three statements per table are idempotent and safe to re-run.
ALTER TABLE SFCC_INVENTORY_DTC.US_INVENTORY
ADD COLUMN IF NOT EXISTS _LOADED_AT TIMESTAMP_TZ;

UPDATE SFCC_INVENTORY_DTC.US_INVENTORY
SET _LOADED_AT = CURRENT_TIMESTAMP()
WHERE _LOADED_AT IS NULL;

ALTER TABLE SFCC_INVENTORY_DTC.US_INVENTORY
MODIFY COLUMN _LOADED_AT SET NOT NULL;

ALTER TABLE SFCC_INVENTORY_DTC.CA_INVENTORY
ADD COLUMN IF NOT EXISTS _LOADED_AT TIMESTAMP_TZ;

UPDATE SFCC_INVENTORY_DTC.CA_INVENTORY
SET _LOADED_AT = CURRENT_TIMESTAMP()
WHERE _LOADED_AT IS NULL;

ALTER TABLE SFCC_INVENTORY_DTC.CA_INVENTORY
MODIFY COLUMN _LOADED_AT SET NOT NULL;

ALTER TABLE SFCC_INVENTORY_DTC.MX_INVENTORY
ADD COLUMN IF NOT EXISTS _LOADED_AT TIMESTAMP_TZ;

UPDATE SFCC_INVENTORY_DTC.MX_INVENTORY
SET _LOADED_AT = CURRENT_TIMESTAMP()
WHERE _LOADED_AT IS NULL;

ALTER TABLE SFCC_INVENTORY_DTC.MX_INVENTORY
MODIFY COLUMN _LOADED_AT SET NOT NULL;
