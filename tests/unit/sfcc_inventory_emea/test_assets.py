"""Unit tests for SFCC EMEA inventory asset wrappers."""

from __future__ import annotations

from typing import Any, Dict, List, cast

import pytest
from dagster_aws import s3
from dagster_snowflake import SnowflakeResource

import dagster
from sharkninja.sfcc_inventory_common import inventory_loader
from sharkninja.sfcc_inventory_emea import _constants, assets

_CASES = [
    (f"sfcc_inventory_emea_{code.lower()}", file_name, table)
    for code, (file_name, table) in _constants.COUNTRY_FILES.items()
] + [
    (f"sfcc_inventory_emea_tiktok_{code.lower()}", file_name, table)
    for code, (file_name, table) in _constants.TIKTOK_COUNTRY_FILES.items()
]


@pytest.mark.parametrize("asset_name,file_name,table_name", _CASES)
def test_country_assets_delegate_to_shared_loader(
    monkeypatch: pytest.MonkeyPatch,
    asset_name: str,
    file_name: str,
    table_name: str,
) -> None:
    """Each EMEA asset calls the shared loader with the spec for its file."""
    asset_fn = getattr(assets, asset_name)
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
    spec = calls[0]["spec"]
    assert spec.bucket_env_var == _constants.AWS_BUCKET_ENV
    assert spec.s3_prefix == _constants.S3_PREFIX
    assert spec.file_name == file_name
    assert spec.schema_name == _constants.SCHEMA_NAME
    assert spec.table_name == table_name
    assert spec.add_loaded_at is True
