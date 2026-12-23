"""Pipeline configuration."""

import enum
import logging

import office365.onedrive.driveitems.driveItem
import pydantic
import yaml
import yaml.parser

import dagster
from sharkninja.dtc_pricing import _constants


class ConfigError(Exception):
    """Custom exception for config errors."""


class Destination(enum.StrEnum):
    """Enum for possible destinations of the promo calendar data."""

    SHARE_POINT = enum.auto()
    SNOWFLAKE = enum.auto()


class PromoConfig(dagster.Config):
    """Configuration for the promo calendar pipeline."""

    year: int
    destinations: list[Destination]


def from_yaml_file(
    logger: logging.Logger,
    config_file: office365.onedrive.driveitems.driveItem.DriveItem,
) -> PromoConfig:
    """Downloads the config file and parses it."""
    _constants.TMP_DIR.mkdir(exist_ok=True)
    local_file_path = _constants.TMP_DIR / "config_file.yml"
    with local_file_path.open("wb") as local_file:
        config_file.download(local_file).execute_query()
    text = local_file_path.read_text()
    try:
        config_dict = yaml.safe_load(text)
    except yaml.YAMLError as yaml_error:
        raise ConfigError(f"Config file contents:\n{text}") from yaml_error
    if not config_dict:
        raise ConfigError("Config file is empty.")
    logger.info(
        "Config file downloaded from SharePoint and parsed. "
        f"Config dict: {config_dict}"
    )
    try:
        config = PromoConfig(**config_dict)
    except (TypeError, pydantic.ValidationError) as error:
        raise ConfigError(f"Config file contents:\n{text}") from error
    logger.info(f"Config object created: {config}")
    return config


def make_run_config(promo_config: PromoConfig) -> dagster.RunConfig:
    """Creates a Dagster run config."""
    return dagster.RunConfig(
        ops={
            asset_name: promo_config
            for asset_name in (
                "dtc_pricing_promo_data_frames",
                "dtc_pricing_promo_share_point",
                "dtc_pricing_promo_gzipped",
            )
        }
    )
