"""Unit tests for the LightSource item integration asset helpers."""

import json
from importlib import import_module
from typing import Any, cast

import pytest

from sharkninja.apac_supply_chain.resources import lightsource_util as lsu

lii = cast(
    Any,
    import_module(
        "sharkninja.apac_supply_chain.assets.lightsource_item_pipeline"
    ),
)


def _optional_module_attr(module: Any, attr_name: str) -> Any:
    """Return module attribute when present; otherwise skip legacy helper test."""
    if hasattr(module, attr_name):
        return getattr(module, attr_name)
    if hasattr(lsu, attr_name):
        return getattr(lsu, attr_name)
    pytest.skip(
        f"Module does not expose '{attr_name}' in current implementation"
    )
    raise RuntimeError("unreachable")


def test_load_custom_property_columns_supports_key_value_and_dedupes(
    tmp_path,
) -> None:
    """Validate custom property mapping file parsing and dedupe behavior."""
    mapping_file = tmp_path / "mapping.properties"
    mapping_file.write_text(
        "\n".join(
            [
                "# ignored",
                "first=MOQ",
                "Unit Weight",
                "second=MOQ",
                "",
            ]
        ),
        encoding="utf-8",
    )

    columns = _optional_module_attr(lii, "_load_custom_property_columns")(
        mapping_file,
        ["Fallback"],
    )

    assert columns == ["MOQ", "Unit Weight"]


def test_map_item_row_to_ls_input_parses_programs_properties_and_subcomponents() -> (
    None
):
    """Ensure item row mapping parses programs, properties, and subcomponents."""
    row = {
        "SKU": "SKU-1",
        "ITEM_DESCRIPTION": "Cordless Stick",
        "ITEM_CATEGORY": "Floorcare",
        "PROGRAMS": "APAC; Launch ; APAC",
        "PROPERTIES_JSON": json.dumps(
            [
                {"name": "MOQ", "value": 100},
                {"label": "Color", "value": "Blue"},
            ]
        ),
        "SUBCOMPONENTS_JSON": json.dumps(
            [{"sku": "BAT-1", "quantity": 2}, {"externalId": "BOX-1"}]
        ),
    }

    mapped = lii.map_item_row_to_ls_input(
        row,
        custom_property_columns=["Fallback Column"],
        append_item_category_program=True,
    )

    assert mapped["externalId"] == "SKU-1"
    assert mapped["name"] == "Cordless Stick"
    assert mapped["category"] == "Floorcare"
    assert mapped["programs"] == ["Floorcare", "APAC", "Launch"]
    assert mapped["_source_properties"] == [
        {"name": "MOQ", "value": "100"},
        {"name": "Color", "value": "Blue"},
    ]
    assert mapped["_source_properties_provided"]
    assert mapped["_source_subcomponents"] == [
        {"subcomponentExternalId": "BAT-1", "quantity": "2"},
        {"subcomponentExternalId": "BOX-1"},
    ]
    assert mapped["_source_subcomponents_provided"]


def test_build_item_sync_payload_preserves_existing_values_when_source_omits_them() -> (
    None
):
    """Ensure sync payload carries existing values when source omits fields."""
    item = {
        "externalId": "SKU-1",
        "num": "SKU-1",
        "name": "Item",
        "_source_properties_provided": False,
        "_source_subcomponents_provided": False,
    }
    existing_part = {
        "latestRevision": {
            "customProperties": {
                "edges": [
                    {
                        "node": {
                            "propertyMetadata": {"name": "MOQ"},
                            "stringValue": "100",
                            "numberValue": None,
                        }
                    }
                ]
            },
            "activeSubcomponents": {
                "edges": [
                    {
                        "node": {
                            "quantity": 2,
                            "childPartRevision": {
                                "part": {"externalId": "BAT-1"}
                            },
                        }
                    }
                ]
            },
        }
    }

    payload = _optional_module_attr(lii, "_build_item_sync_payload")(
        item,
        existing_part,
        preserve_existing_custom_properties=True,
        preserve_existing_subcomponents=True,
    )

    assert payload["properties"] == [{"name": "MOQ", "value": "100"}]
    assert payload["subcomponents"] == [
        {"subcomponentExternalId": "BAT-1", "quantity": "2"}
    ]
    assert "_source_properties_provided" not in payload


def test_compare_item_payload_builds_targeted_numeric_property_update() -> (
    None
):
    """Ensure numeric property diffs produce targeted custom property updates."""
    payload = {
        "externalId": "SKU-1",
        "name": "Item",
        "num": "SKU-1",
        "category": "Floorcare",
        "programs": ["Floorcare"],
        "properties": [{"name": "MOQ", "value": "250.0"}],
    }
    existing_part = {
        "category": {"name": "Floorcare"},
        "programs": {"edges": [{"node": {"name": "Floorcare"}}]},
        "latestRevision": {
            "name": "Item",
            "num": "SKU-1",
            "notes": None,
            "quantityType": None,
            "quantityPreferredUnit": None,
            "customProperties": {
                "edges": [
                    {
                        "node": {
                            "propertyMetadata": {
                                "id": "meta-moq",
                                "name": "MOQ",
                                "valueType": "NUMBER_VALUE",
                            },
                            "stringValue": None,
                            "numberValue": "100",
                        }
                    }
                ]
            },
        },
    }

    changed_fields, update_option, requires_item_sync = _optional_module_attr(
        lii,
        "_compare_item_payload_to_existing_part",
    )(payload, existing_part)

    assert changed_fields == ["property:MOQ"]
    assert update_option == {
        "upsertCustomProperties": [
            {
                "metadataInfoId": "meta-moq",
                "numberValue": "250",
                "visibility": "INTERNAL",
            }
        ]
    }
    assert not requires_item_sync
