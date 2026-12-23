"""Assets for truncating and loading SFCC EMEA inventory into Snowflake."""

from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.common import constants
from sharkninja.sfcc_inventory_common import inventory_loader

from . import _constants


def _build_country_asset(
    country_code: str,
    file_name: str,
    table_name: str,
    *,
    channel: str = "",
) -> dagster.AssetsDefinition:
    """Builds a Dagster asset that loads a single country's inventory CSV."""

    channel_segment = f"{channel}_" if channel else ""
    asset_name = f"sfcc_inventory_emea_{channel_segment}{country_code.lower()}"
    channel_label = f"{channel.replace('_', ' ').title()} " if channel else ""
    doc = (
        f"SFCC {country_code} EMEA {channel_label}inventory loaded into "
        "Snowflake."
    )

    @dagster.asset(
        name=asset_name,
        compute_kind=constants.SNOWFLAKE,
        group_name=_constants.GROUP_NAME,
    )
    def _country_asset(
        context: dagster.AssetExecutionContext,
        s3_resource: s3.S3Resource,
        snowflake: SnowflakeResource,
    ) -> None:
        spec = inventory_loader.RegionLoadSpec(
            bucket_env_var=_constants.AWS_BUCKET_ENV,
            s3_prefix=_constants.S3_PREFIX,
            file_name=file_name,
            schema_name=_constants.SCHEMA_NAME,
            table_name=table_name,
            add_loaded_at=True,
        )
        inventory_loader.load_region_inventory(
            context, s3_resource, snowflake, spec
        )

    _country_asset.__doc__ = doc
    return _country_asset


# Storefront-channel files: one asset per EMEA country.
for _country_code, (
    _file_name,
    _table_name,
) in _constants.COUNTRY_FILES.items():
    globals()[f"sfcc_inventory_emea_{_country_code.lower()}"] = (
        _build_country_asset(_country_code, _file_name, _table_name)
    )

# TikTok Shop marketplace files: parallel set of assets for the TikTok sales
# channel, landing in dedicated `TIKTOK_{COUNTRY}_INVENTORY` tables.
for _country_code, (
    _file_name,
    _table_name,
) in _constants.TIKTOK_COUNTRY_FILES.items():
    globals()[f"sfcc_inventory_emea_tiktok_{_country_code.lower()}"] = (
        _build_country_asset(
            _country_code, _file_name, _table_name, channel="tiktok"
        )
    )
