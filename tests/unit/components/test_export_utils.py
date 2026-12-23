"""Unit tests for the shared export helpers in ``_export_utils``."""

from __future__ import annotations

from unittest import mock

import pandas as pd

from sharkninja.components import _export_utils


def test_export_query_to_s3_merges_extra_metadata() -> None:
    """Default metadata is returned and ``extra_metadata`` is merged in."""
    context = mock.MagicMock()
    dataframe = pd.DataFrame({"a": [1, 2], "b": [3, 4]})
    with mock.patch.object(
        _export_utils.pd, "read_sql", return_value=iter([dataframe])
    ):
        result = _export_utils.export_query_to_s3(
            context,
            query="SELECT 1",
            key="tiktok_ads/ad_history/2026-01-01/09.csv.gz",
            bucket="sn-prod-kyra-data",
            extra_metadata={"run_hour": "2026-01-01T09:00:00-05:00"},
        )
    metadata = result.metadata
    assert metadata is not None
    assert metadata["rows"] == 2
    assert metadata["columns"] == 2
    assert metadata["run_hour"] == "2026-01-01T09:00:00-05:00"
    assert (
        metadata["s3_uri"]
        == "s3://sn-prod-kyra-data/tiktok_ads/ad_history/2026-01-01/09.csv.gz"
    )
    s3_client = context.resources.new_s3_resource.get_client.return_value
    s3_client.upload_file.assert_called_once()


def test_export_query_to_s3_without_extra_metadata() -> None:
    """The default metadata keys are present when no extra metadata is given."""
    context = mock.MagicMock()
    dataframe = pd.DataFrame({"a": [1]})
    with mock.patch.object(
        _export_utils.pd, "read_sql", return_value=iter([dataframe])
    ):
        result = _export_utils.export_query_to_s3(
            context,
            query="SELECT 1",
            key="k/2026-01-01/09.csv.gz",
            bucket="b",
        )
    assert set(result.metadata or {}) >= {
        "rows",
        "columns",
        "bytes",
        "format",
        "s3_uri",
    }
