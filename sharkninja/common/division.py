"""Constructs wherewith to divide data.

The constructs belong to a hierarchy. At the lowest level of the
hierarchy is a domain. Each domain is independent of other domains. A
domain contains one or more data sets. Each data set may be partitioned.
"""

import abc
import dataclasses
import datetime
import pathlib
import re
from typing import Final

from sharkninja.common import env_id

DOMAIN_NAME: Final = "domain_name"
DATA_SET_NAME: Final = "data_set_name"
COMPRESSED_CSV: Final = ".csv.gz"


class _DivisionName(abc.ABC):
    """A name of a division."""

    _HYPHEN: Final = "-"
    _UNDERSCORE: Final = "_"

    def __init__(self, value: str) -> None:
        if not re.fullmatch("[a-z_][a-z0-9_-]+", value):
            # The name should be a valid Snowflake identifier
            # <https://docs.snowflake.com/en/sql-reference/identifiers-syntax>.
            raise ValueError(f'The value "{value}" is an invalid identifer.')
        self._value = value
        self._hyphenated = self._value.replace(self._UNDERSCORE, self._HYPHEN)

    def __str__(self) -> str:
        return self._value

    @property
    def hyphenated(self) -> str:
        """The name with hyphens instead of underscores."""
        return self._hyphenated


# pylint: disable=too-few-public-methods
class DomainName(_DivisionName):
    """The name of a domain."""


class DataSetName(_DivisionName):
    """The name of a data set.

    A data set belongs to a domain.
    """


# pylint: enable=too-few-public-methods


@dataclasses.dataclass(frozen=True)
class FileDef(abc.ABC):
    """The definition of file.

    Attributes:
        path: The relative file storage system path.
        extension: The file extension.
    """

    path: pathlib.Path = dataclasses.field(init=False)
    extension: str = COMPRESSED_CSV


@dataclasses.dataclass(frozen=True)
class DataSetDef(abc.ABC):
    """The definition of a data set.

    Attributes:
        domain_name: The name of the domain to which the data set
            belongs.
        data_set_name: The data set's name.
        path: The data set's relative file storage system path.
    """

    domain_name: DomainName
    raw_data_set_name: dataclasses.InitVar[str]
    data_set_name: DataSetName = dataclasses.field(init=False)
    path: pathlib.Path = dataclasses.field(init=False)

    def __post_init__(self, raw_data_set_name: str) -> None:
        """Sets attribute values.

        Args:
            raw_data_set_name: The data set's weakly typed name.
        """
        data_set_name = DataSetName(raw_data_set_name)
        object.__setattr__(self, DATA_SET_NAME, data_set_name)
        path = (
            env_id.path
            / self.domain_name.hyphenated
            / self.data_set_name.hyphenated
        )
        object.__setattr__(self, "path", path)


@dataclasses.dataclass(frozen=True)
class PartitionedDataSetDef(DataSetDef):
    """The definition of a partitioned data set.

    When in a file storage system, a partitioned data set consists of
    many files, one file for each partition.
    """


@dataclasses.dataclass(frozen=True)
class UnpartitionedDataSetDef(FileDef, DataSetDef):
    """The definition of an unpartitioned data set.

    When in a file storage system, an unpartitioned data set consists of
    one file.

    Attributes:
    """

    def __post_init__(self, raw_data_set_name: str) -> None:
        """Appends a file extension to `path`."""
        super().__post_init__(raw_data_set_name)
        path = self.path.with_suffix(self.extension)
        object.__setattr__(self, "path", path)


@dataclasses.dataclass(frozen=True, kw_only=True)
class PartitionDef(FileDef, abc.ABC):
    """Base definition of a partition."""

    data_set_def: PartitionedDataSetDef
    path_relative_to_data_set: pathlib.Path = dataclasses.field(init=False)


@dataclasses.dataclass(frozen=True, kw_only=True)
class DailyPartitionDef(PartitionDef):
    """Definition of a daily partition.

    Attributes:
        data_set_def: The data set to which this partition belongs.
        date: A date.
        path_relative_to_data_set: The path of this partition relative
            to the data set's path.
    """

    date: datetime.date

    def __post_init__(self) -> None:
        date_dirs = self.date.strftime("%Y/%m/%d")
        date_path = pathlib.Path(date_dirs)
        path_tail = date_path.with_suffix(self.extension)
        path = self.data_set_def.path / path_tail
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)


@dataclasses.dataclass(frozen=True, kw_only=True)
class HourlyPartitionDef(PartitionDef):
    """Definition of an hourly partition."""

    timestamp: datetime.datetime

    def __post_init__(self) -> None:
        dt_dirs = self.timestamp.strftime("%Y/%m/%d/%H")
        dt_path = pathlib.Path(dt_dirs)
        path_tail = dt_path.with_suffix(self.extension)
        path = self.data_set_def.path / path_tail
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "path_relative_to_data_set", path_tail)
