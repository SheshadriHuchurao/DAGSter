"""Unit tests for sharkninja.trackit.assets.shipments."""

import gzip
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.trackit import _constants
from sharkninja.trackit.assets import shipments


def _compute(asset: Any) -> Any:
    """Returns the undecorated compute function for a Dagster asset."""
    return asset.op.compute_fn.decorated_fn  # type: ignore[union-attr]


class TestTrackitShipmentsToS3:
    """Tests for the trackit_shipments_to_s3 asset."""

    @patch(
        "sharkninja.trackit.assets.shipments._api.fetch_all_active_shipments"
    )
    @patch("sharkninja.trackit.assets.shipments.dagster.EnvVar")
    def test_gzips_and_uploads_dated_key(
        self, mock_envvar: MagicMock, mock_fetch: MagicMock
    ) -> None:
        """Uploads the gzipped payload to a dated key and returns path+count."""
        raw = b'[{"shipmentNum": "A1"}]'
        mock_fetch.return_value = (raw, 1)
        mock_envvar.return_value.get_value.side_effect = [
            "secret_key",
            "test-bucket",
        ]
        s3_resource = MagicMock()
        s3_client = MagicMock()
        s3_resource.get_client.return_value = s3_client
        context = MagicMock()

        file_path, count = _compute(shipments.trackit_shipments_to_s3)(
            cast(Any, context), s3_resource
        )

        assert count == 1
        # Timestamp-versioned file under a per-day partition.
        assert file_path.startswith("dt=")
        assert f"/{_constants.OUTPUT_FILE_STEM}_" in file_path
        assert file_path.endswith("." + _constants.OUTPUT_FILE_EXT)
        kwargs = s3_client.put_object.call_args[1]
        assert kwargs["Bucket"] == "test-bucket"
        assert kwargs["Key"].startswith(_constants.S3_PREFIX + "/dt=")
        assert kwargs["Key"].endswith("." + _constants.OUTPUT_FILE_EXT)
        # Body is the gzip of the exact raw bytes (fidelity preserved).
        assert gzip.decompress(kwargs["Body"]) == raw

    @patch(
        "sharkninja.trackit.assets.shipments._api.fetch_all_active_shipments"
    )
    @patch("sharkninja.trackit.assets.shipments.dagster.EnvVar")
    def test_raises_when_api_key_missing(
        self, mock_envvar: MagicMock, mock_fetch: MagicMock
    ) -> None:
        """Raises a clear error when the API key env var is unset."""
        mock_envvar.return_value.get_value.return_value = None
        with pytest.raises(ValueError, match=_constants.API_KEY_ENV_VAR):
            _compute(shipments.trackit_shipments_to_s3)(
                cast(Any, MagicMock()), MagicMock()
            )
        mock_fetch.assert_not_called()

    @patch(
        "sharkninja.trackit.assets.shipments._api.fetch_all_active_shipments"
    )
    @patch("sharkninja.trackit.assets.shipments.dagster.EnvVar")
    def test_raises_on_zero_shipments(
        self, mock_envvar: MagicMock, mock_fetch: MagicMock
    ) -> None:
        """Fails fast on an empty payload so the overwrite cannot wipe data."""
        mock_envvar.return_value.get_value.side_effect = ["secret_key"]
        mock_fetch.return_value = (b"[]", 0)
        s3_resource = MagicMock()
        with pytest.raises(ValueError, match="0 active shipments"):
            _compute(shipments.trackit_shipments_to_s3)(
                cast(Any, MagicMock()), s3_resource
            )
        s3_resource.get_client.return_value.put_object.assert_not_called()


class TestTrackitShipmentsSnowflakeStage:
    """Tests for the trackit_shipments_snowflake_stage asset."""

    @patch("sharkninja.trackit.assets.shipments._snowflake.Client")
    def test_creates_tables_and_stage(
        self, mock_client_cls: MagicMock
    ) -> None:
        """Creates tables and stage and passes through path + count."""
        snowflake = MagicMock()
        conn = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = conn
        client = MagicMock()
        mock_client_cls.return_value = client

        result = _compute(shipments.trackit_shipments_snowflake_stage)(
            cast(Any, MagicMock()), ("dt=2026-07-15/x.json.gz", 99), snowflake
        )

        assert result == ("dt=2026-07-15/x.json.gz", 99)
        client.create_tables.assert_called_once_with()
        client.create_stage_from_env_vars.assert_called_once_with(
            _constants.S3_PREFIX, _constants.SHIPMENTS_STAGE
        )


class TestTrackitLoadShipmentsToSnowflake:
    """Tests for the trackit_load_shipments_to_snowflake asset."""

    @patch("sharkninja.trackit.assets.shipments._snowflake.Client")
    def test_loads_and_reports_row_count(
        self, mock_client_cls: MagicMock
    ) -> None:
        """Loads the staged file and reports the matching row count."""
        snowflake = MagicMock()
        conn = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = conn
        client = MagicMock()
        client.count_staging_rows.return_value = 10819
        client.count_rows.return_value = 10819
        mock_client_cls.return_value = client

        result = _compute(shipments.trackit_load_shipments_to_snowflake)(
            cast(Any, MagicMock()),
            ("dt=2026-07-15/x.json.gz", 10819),
            snowflake,
        )

        client.load_staging.assert_called_once_with("dt=2026-07-15/x.json.gz")
        client.swap_into_table.assert_called_once_with()
        assert result.metadata == {
            "row_count": 10819,
            "source_record_count": 10819,
        }

    @patch("sharkninja.trackit.assets.shipments._snowflake.Client")
    def test_mismatch_does_not_swap(self, mock_client_cls: MagicMock) -> None:
        """A staged-count mismatch fails BEFORE the swap, leaving the live
        table untouched.
        """
        snowflake = MagicMock()
        conn = MagicMock()
        snowflake.get_connection.return_value.__enter__.return_value = conn
        client = MagicMock()
        client.count_staging_rows.return_value = 10818  # != source
        mock_client_cls.return_value = client

        with pytest.raises(ValueError, match="Row count mismatch"):
            _compute(shipments.trackit_load_shipments_to_snowflake)(
                cast(Any, MagicMock()),
                ("dt=2026-07-15/x.json.gz", 10819),
                snowflake,
            )
        client.load_staging.assert_called_once_with("dt=2026-07-15/x.json.gz")
        client.swap_into_table.assert_not_called()  # live table protected
