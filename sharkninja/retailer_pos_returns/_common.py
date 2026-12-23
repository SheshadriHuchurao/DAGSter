"""Code shared across this package."""

import abc
import pathlib

import dagster
from sharkninja.retailer_pos_returns import _constants


class Config(abc.ABC):
    """Configuration for a retailer POS returns data pipeline."""

    partitions_def: dagster.DynamicPartitionsDefinition
    _sftp_dir_name: str

    @property
    def sftp_dir(self) -> pathlib.Path:
        """Returns the SFTP directory for the data."""
        return _constants.SFTP_ROOT_DIR / self._sftp_dir_name
