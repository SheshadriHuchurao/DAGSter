"""In this module are tests of the module `division`."""

import datetime
import pathlib

import pytest

from sharkninja.common import division


def test_data_set_name() -> None:
    """Tests the class `DataSetName`."""
    data_set_name = division.DataSetName("engagements")
    assert data_set_name.hyphenated == "engagements"
    assert f"{data_set_name}" == "engagements"


def test_data_set_name_invalid_char() -> None:
    """Tests the class `DataSetName` with an invalid character."""
    with pytest.raises(
        ValueError,
        match='The value "some reports" is an invalid identifer.',
    ):
        division.DataSetName("some reports")


def test_data_set_name_empty() -> None:
    """Tests the class `DataSetName` with an empty value."""
    with pytest.raises(
        ValueError,
        match='The value "" is an invalid identifer.',
    ):
        division.DataSetName("")


def test_partitioned_data_set_def() -> None:
    """Tests the class `PartitionedDataSetDef`."""
    domain_name = division.DomainName("moria")
    data_set_def = division.PartitionedDataSetDef(domain_name, "chambers")
    assert str(data_set_def.path).startswith("dev/")
    assert str(data_set_def.path).endswith("/moria/chambers")


def test_unpartitioned_data_set_def() -> None:
    """Tests the class `UnpartitionedDataSetDef`."""
    domain_name = division.DomainName("gondor")
    default_extension = division.UnpartitionedDataSetDef(domain_name, "cities")
    assert default_extension.domain_name == domain_name
    assert str(default_extension.data_set_name) == "cities"
    assert str(default_extension.path).startswith("dev/")
    assert str(default_extension.path).endswith("/gondor/cities.csv.gz")
    custom_extension = division.UnpartitionedDataSetDef(
        domain_name, "citizens", extension=".tsv.zip"
    )
    assert custom_extension.domain_name == domain_name
    assert str(custom_extension.data_set_name) == "citizens"
    assert str(custom_extension.path).endswith("/gondor/citizens.tsv.zip")


def test_daily_partition_def() -> None:
    """Tests the class `DailyPartitionDef`."""
    domain_name = division.DomainName("mirkwood_creatures")
    a_data_set_def = division.PartitionedDataSetDef(domain_name, "big_spiders")
    partition_def = division.DailyPartitionDef(
        data_set_def=a_data_set_def,
        date=datetime.date(2024, 9, 10),
    )
    assert partition_def.data_set_def == a_data_set_def
    assert str(partition_def.path).endswith(
        "/mirkwood-creatures/big-spiders/2024/09/10.csv.gz"
    )
    assert partition_def.path_relative_to_data_set == pathlib.Path(
        "2024/09/10.csv.gz"
    )


def test_hourly_partition_def() -> None:
    """Tests the class `HourlyPartitionDef`."""
    domain_name = division.DomainName("fangorn")
    data_set_def = division.PartitionedDataSetDef(domain_name, "ents")
    partition_def = division.HourlyPartitionDef(
        data_set_def=data_set_def,
        timestamp=datetime.datetime(2024, 9, 10, 15),
    )
    assert partition_def.data_set_def == data_set_def
    assert str(partition_def.path).endswith(
        "/fangorn/ents/2024/09/10/15.csv.gz"
    )
    assert partition_def.path_relative_to_data_set == pathlib.Path(
        "2024/09/10/15.csv.gz"
    )
