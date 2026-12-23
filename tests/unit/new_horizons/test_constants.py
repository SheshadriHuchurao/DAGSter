"""This module contains a test of the module `constants`."""

from sharkninja.new_horizons import _constants


def test_partitions_def() -> None:
    """Tests the constant `PARTITIONS_DEF`."""
    keys = _constants.PARTITIONS_DEF.get_partition_keys()
    assert len(keys) == 14
    for key in keys:
        assert key.startswith(_constants.TO_SNOWFLAKE)
        assert key.count("/") == 1
        assert key.endswith(".zip") or key.endswith(".txt")
    assert "NewHorizons_SNDW_to_Snowflake/NewHorizonDomesticPO.zip" in keys
    assert "NewHorizons_SNDW_to_Snowflake_Test/NewHorizonItems.zip" in keys
