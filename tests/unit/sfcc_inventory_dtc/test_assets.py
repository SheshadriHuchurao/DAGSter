"""Unit tests for SFCC DTC inventory asset wrappers."""

from __future__ import annotations

from typing import Any, Dict, List, cast

import pytest
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.sfcc_inventory_common import inventory_loader
from sharkninja.sfcc_inventory_dtc import _constants, assets


@pytest.mark.parametrize(
    "asset_fn,file_name,table_name",
    [
        (
            assets.sfcc_inventory_ca,
            _constants.CA_FILE_NAME,
            _constants.CA_TABLE_NAME,
        ),
        (
            assets.sfcc_inventory_mx,
            _constants.MX_FILE_NAME,
            _constants.MX_TABLE_NAME,
        ),
        (
            assets.sfcc_inventory_us,
            _constants.US_FILE_NAME,
            _constants.US_TABLE_NAME,
        ),
        (
            assets.sfcc_inventory_tiktok_mx,
            _constants.TIKTOK_MX_FILE_NAME,
            _constants.TIKTOK_MX_TABLE_NAME,
        ),
        (
            assets.sfcc_inventory_tiktok_us,
            _constants.TIKTOK_US_FILE_NAME,
            _constants.TIKTOK_US_TABLE_NAME,
        ),
    ],
)
def test_asset_wrappers_delegate_to_shared_loader(
    monkeypatch: pytest.MonkeyPatch,
    asset_fn: Any,
    file_name: str,
    table_name: str,
) -> None:
    """Each DTC region asset calls the shared loader with the right spec."""
    context = dagster.build_op_context()
    s3_resource = cast(s3.S3Resource, object())
    snowflake = cast(SnowflakeResource, object())

    calls: List[Dict[str, Any]] = []

    def _fake_loader(
        loader_context: Any,
        loader_s3: Any,
        loader_snowflake: Any,
        spec: inventory_loader.RegionLoadSpec,
    ) -> None:
        """Stub for ``load_region_inventory`` capturing arguments."""
        calls.append(
            {
                "context": loader_context,
                "s3": loader_s3,
                "snowflake": loader_snowflake,
                "spec": spec,
            }
        )

    monkeypatch.setattr(
        inventory_loader, "load_region_inventory", _fake_loader
    )

    asset_fn(context=context, s3_resource=s3_resource, snowflake=snowflake)

    assert len(calls) == 1
    call = calls[0]
    assert call["context"] is context
    assert call["s3"] is s3_resource
    assert call["snowflake"] is snowflake
    spec = call["spec"]
    assert spec.bucket_env_var == _constants.AWS_BUCKET_ENV
    assert spec.s3_prefix == _constants.S3_PREFIX
    assert spec.file_name == file_name
    assert spec.schema_name == _constants.SCHEMA_NAME
    assert spec.table_name == table_name
    assert spec.add_loaded_at is True
