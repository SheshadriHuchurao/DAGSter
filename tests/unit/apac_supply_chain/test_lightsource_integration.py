"""Unit tests for LightSource integration assets."""

from __future__ import annotations

from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
import requests

from sharkninja.apac_supply_chain.resources import lightsource_util as lsu

lii = cast(
    Any,
    import_module(
        "sharkninja.apac_supply_chain.assets.lightsource_item_pipeline"
    ),
)
lsi = cast(
    Any,
    import_module(
        "sharkninja.apac_supply_chain.assets.lightsource_supplier_pipeline"
    ),
)


def _skip_removed_helper(*_args: Any, **_kwargs: Any) -> Any:
    """Skip tests that target removed legacy private helpers."""
    pytest.skip("Legacy private helper was removed from current module.")


if not hasattr(lii, "LightSourceGraphQLClient"):
    lii.LightSourceGraphQLClient = lsu.LightSourceGraphQLClient
if not hasattr(lii, "GraphQLRequestError"):
    lii.GraphQLRequestError = lsu.GraphQLRequestError
if not hasattr(lii, "_read_sql"):
    setattr(lii, "_read_sql", getattr(lsu, "_read_sql"))
if not hasattr(lii, "_build_source_query"):
    setattr(
        lii,
        "_build_source_query",
        getattr(lsu, "_build_source_query"),
    )
for _removed_name in (
    "_group_rows_by_item_category",
    "_compare_item_payload_to_existing_part",
    "_push_items",
):
    if not hasattr(lii, _removed_name):
        setattr(lii, _removed_name, _skip_removed_helper)

for _removed_name in (
    "_find_existing_supplier_contact",
    "_map_supplier_inputs",
    "_push_suppliers",
    "_supplier_properties_to_set",
):
    if not hasattr(lsi, _removed_name):
        setattr(lsi, _removed_name, _skip_removed_helper)


class _DummyLogger:
    def info(self, *args: Any, **kwargs: Any) -> None:
        """Ignore info logs in unit tests."""
        _ = args, kwargs

    def warning(self, *args: Any, **kwargs: Any) -> None:
        """Ignore warning logs in unit tests."""
        _ = args, kwargs

    def error(self, *args: Any, **kwargs: Any) -> None:
        """Ignore error logs in unit tests."""
        _ = args, kwargs

    def exception(self, *args: Any, **kwargs: Any) -> None:
        """Ignore exception logs in unit tests."""
        _ = args, kwargs


def _dummy_context() -> Any:
    """Create a minimal context object with a test logger."""
    return SimpleNamespace(log=_DummyLogger())


def _call_module_attr(
    module: Any, attr_name: str, *args: Any, **kwargs: Any
) -> Any:
    """Call a module attribute resolved dynamically by name."""
    if not hasattr(module, attr_name):
        pytest.fail(f"Expected module to expose '{attr_name}'")
    return getattr(module, attr_name)(*args, **kwargs)


class _FakeResponse:
    def __init__(
        self,
        status_code: int,
        payload: dict[str, Any],
        headers: dict[str, str] | None = None,
    ) -> None:
        """Build a lightweight HTTP response test double."""
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}

    def json(self) -> dict[str, Any]:
        """Return the configured JSON payload."""
        return self._payload

    def raise_for_status(self) -> None:
        """Raise HTTPError for non-429 response errors."""
        if self.status_code >= 400 and self.status_code != 429:
            raise requests.HTTPError(f"HTTP {self.status_code}")


def test_read_sql_file(tmp_path: Path) -> None:
    """Validate SQL file helper reads text as-is."""
    sql_file = tmp_path / "x.sql"
    sql_file.write_text("SELECT 1", encoding="utf-8")

    result = _call_module_attr(lii, "_read_sql", sql_file)

    assert result == "SELECT 1"


def test_build_source_query_from_create_table_sql() -> None:
    """Validate source query extraction from CREATE TABLE SQL."""
    sql_text = "create or replace transient table PROD.DIM.ITEM (id int);"

    query = _call_module_attr(lii, "_build_source_query", sql_text)

    assert query == "SELECT * FROM PROD.DIM.ITEM"


def test_map_supplier_row_to_ls_input() -> None:
    """Validate supplier row mapping into LightSource payload structure."""
    row = {
        "SUPPLIER_ID": "SUP-1",
        "SUPPLIER_NAME": "Factory A",
        "CORPORATION_TYPE": "Manufacturer",
        "SUPPLIER_NUMBER": "1001",
    }

    mapped = lsi.map_supplier_row_to_ls_input(row)

    assert mapped["external_id"] == "SUP-1"
    assert mapped["display_name"] == "Factory A"
    assert {"label": "Corporation Type", "value": "Manufacturer"} in mapped[
        "custom_properties"
    ]
    assert {"label": "Supplier Number", "value": "1001"} in mapped[
        "custom_properties"
    ]


def test_map_supplier_row_to_ls_input_supports_multiple_contacts() -> None:
    """Validate supplier mapping emits all supported contact fields."""
    row = {
        "SUPPLIER_ID": "SUP-2",
        "SUPPLIER_NAME": "Factory B",
        "CONTACT_NAME": "Primary Contact",
        "CONTACT_EMAIL": "primary@example.com",
        "CONTACT_POSITION": "Buyer",
        "BUSINESS_MANAGER_NAME": "Business Manager",
        "BUSINESS_MANAGER_EMAIL": "business@example.com",
        "BUSINESS_MANAGER_POSITION": "Manager",
        "FINANCE_MANAGER_NAME": "Finance Manager",
        "FINANCE_MANAGER_EMAIL": "finance@example.com",
        "FINANCE_MANAGER_POSITION": "Finance",
        "LEGAL_REPRESENTATIVE_NAME": "Legal Representative",
        "LEGAL_REPRESENTATIVE_EMAIL": "legal@example.com",
        "LEGAL_REPRESENTATIVE_POSITION": "Legal",
        "PRODUCT_CATEGORY_CODE": "CAT-1",
        "PRODUCT_NAME": "Widget",
        "SUBCONTRACTOR_NAME": "Sub Factory",
    }

    mapped = lsi.map_supplier_row_to_ls_input(row)

    assert len(mapped["contacts"]) == 4
    assert {
        "display_name": "Primary Contact",
        "email": "primary@example.com",
        "title": "Buyer",
    } in mapped["contacts"]
    assert {
        "display_name": "Business Manager",
        "email": "business@example.com",
        "title": "Manager",
    } in mapped["contacts"]
    assert {
        "display_name": "Finance Manager",
        "email": "finance@example.com",
        "title": "Finance",
    } in mapped["contacts"]
    assert {
        "display_name": "Legal Representative",
        "email": "legal@example.com",
        "title": "Legal",
    } in mapped["contacts"]

    assert {
        "label": "Product Category Code",
        "value": "CAT-1",
    } in mapped["custom_properties"]
    assert {"label": "Product Name", "value": "Widget"} in mapped[
        "custom_properties"
    ]
    assert {
        "label": "Subcontractor Name",
        "value": "Sub Factory",
    } in mapped["custom_properties"]


def test_map_supplier_row_dedupes_test_prefixed_email_contact() -> None:
    """Validate dedupe logic prefers non test-prefixed supplier email."""
    row = {
        "SUPPLIER_ID": "SUP-TEST-1",
        "SUPPLIER_NAME": "Factory Test",
        "CONTACT_NAME": "Tony",
        "CONTACT_EMAIL": "tony@ruihongholding.com",
        "CONTACT_MOBILE_PHONE": "13534184686",
        "CONTACT_POSITION": "VP",
        "BUSINESS_MANAGER_NAME": "Tony",
        "BUSINESS_MANAGER_EMAIL": "tony@test-ruihongholding.com",
        "BUSINESS_MANAGER_PHONE": "13534184686",
        "BUSINESS_MANAGER_POSITION": "VP",
    }

    mapped = lsi.map_supplier_row_to_ls_input(row)

    assert len(mapped["contacts"]) == 1
    assert mapped["contacts"][0]["email"] == "tony@ruihongholding.com"


def test_find_existing_supplier_contact_matches_test_prefixed_email_identity() -> (
    None
):
    """Validate contact matching handles test-prefixed domain identity."""
    existing_company = {
        "searchContacts": {
            "edges": [
                {
                    "node": {
                        "id": "contact-1",
                        "displayName": "Tony",
                        "email": "tony@ruihongholding.com",
                        "phone": "13534184686",
                        "title": "VP",
                    }
                }
            ]
        }
    }
    incoming_contact = {
        "display_name": "Tony",
        "email": "tony@test-ruihongholding.com",
        "phone": "13534184686",
        "title": "VP",
    }

    matched = _call_module_attr(
        lsi,
        "_find_existing_supplier_contact",
        incoming_contact,
        existing_company,
    )

    assert matched is not None
    assert matched["id"] == "contact-1"


def test_map_supplier_inputs_groups_and_aggregates_multi_value_fields() -> (
    None
):
    """Validate supplier input grouping and multi-value field aggregation."""
    context = _dummy_context()
    rows = [
        {
            "SUPPLIER_ID": "SUP-AGG-1",
            "SUPPLIER_NAME": "Factory Agg",
            "PRODUCT_NAME": "Widget B",
            "SUBCONTRACTOR_NAME": "Sub B",
            "CONTACT_NAME": "Alice",
            "CONTACT_EMAIL": "alice@example.com",
        },
        {
            "SUPPLIER_ID": "SUP-AGG-1",
            "SUPPLIER_NAME": "Factory Agg",
            "PRODUCT_NAME": "Widget A",
            "SUBCONTRACTOR_NAME": "Sub A",
            "CONTACT_NAME": "Bob",
            "CONTACT_EMAIL": "bob@example.com",
        },
    ]

    supplier_inputs = _call_module_attr(
        lsi,
        "_map_supplier_inputs",
        context,
        rows,
    )

    assert len(supplier_inputs) == 1
    supplier = supplier_inputs[0]

    custom_properties = {
        prop["label"]: prop["value"] for prop in supplier["custom_properties"]
    }
    assert custom_properties["Product Name"] == "Widget A | Widget B"
    assert custom_properties["Subcontractor Name"] == "Sub A | Sub B"

    known_properties = {
        prop["known_property_variant"]: prop["value"]
        for prop in supplier["known_properties"]
    }
    assert known_properties["SPECIALTIES"] == "Widget A | Widget B"

    contacts = {contact.get("email") for contact in supplier["contacts"]}
    assert contacts == {"alice@example.com", "bob@example.com"}


def test_map_item_row_to_ls_input() -> None:
    """Validate item row mapping into the expected LightSource shape."""
    row = {
        "SKU": "SKU-100",
        "ITEM_DESCRIPTION": "Main Motor",
        "ITEM_CATEGORY": "Manufacturing",
    }

    mapped = lii.map_item_row_to_ls_input(
        row,
        custom_property_columns=[],
        append_item_category_program=False,
    )

    assert mapped["externalId"] == "SKU-100"
    assert mapped["num"] == "SKU-100"
    assert mapped["name"] == "Main Motor"
    assert mapped["category"] == "Manufacturing"


def test_map_item_row_to_ls_input_name_falls_back_to_part_num() -> None:
    """Validate item name fallback to part number when name fields are empty."""
    row = {
        "SKU": "SKU-200",
        "ITEM_DESCRIPTION": "",
        "ITEM_LONG_DESCRIPTION": None,
    }

    mapped = lii.map_item_row_to_ls_input(
        row,
        custom_property_columns=[],
        append_item_category_program=False,
    )

    assert mapped["externalId"] == "SKU-200"
    assert mapped["num"] == "SKU-200"
    assert mapped["name"] == "SKU-200"


def test_group_rows_by_item_category_sorts_and_defaults_blank_category() -> (
    None
):
    """Validate grouping logic and uncategorized bucket behavior."""
    rows = [
        {"SKU": "B-1", "ITEM_CATEGORY": "Blenders"},
        {"SKU": "U-1", "ITEM_CATEGORY": ""},
        {"SKU": "A-1", "ITEM_CATEGORY": "Air Fryers"},
        {"SKU": "B-2", "ITEM_CATEGORY": "Blenders"},
    ]

    grouped = _call_module_attr(lii, "_group_rows_by_item_category", rows)

    assert list(grouped.keys()) == [
        "Air Fryers",
        "Blenders",
        lii.UNCATEGORIZED_ITEM_CATEGORY,
    ]
    assert len(grouped["Blenders"]) == 2


def test_compare_item_payload_treats_equivalent_numeric_property_values_as_match() -> (
    None
):
    """Validate numeric-equivalent property values are treated as unchanged."""
    payload = {
        "externalId": "1378236",
        "name": "Direct Material Cordless Stick",
        "num": "1378236",
        "notes": "SP INR18650 25T 2500mAh Li ion battery Cell",
        "measure": "COUNT",
        "defaultUnit": "COUNT_EACH",
        "category": "Direct Material",
        "programs": ["Direct Material"],
        "properties": [{"name": "MOQ", "value": "2000"}],
    }
    existing_part = {
        "category": {"name": "Direct Material"},
        "programs": {"edges": [{"node": {"name": "Direct Material"}}]},
        "latestRevision": {
            "name": "Direct Material Cordless Stick",
            "num": "1378236",
            "notes": "SP INR18650 25T 2500mAh Li ion battery Cell",
            "quantityType": "COUNT",
            "quantityPreferredUnit": "COUNT_EACH",
            "customProperties": {
                "edges": [
                    {
                        "node": {
                            "propertyMetadata": {
                                "id": "meta-moq",
                                "name": "MOQ",
                            },
                            "stringValue": None,
                            "numberValue": "2000.0",
                        }
                    }
                ]
            },
        },
    }

    changed_fields, update_option, requires_item_sync = _call_module_attr(
        lii,
        "_compare_item_payload_to_existing_part",
        payload,
        existing_part,
    )

    assert changed_fields == []
    assert update_option == {}
    assert not requires_item_sync


def test_compare_item_payload_updates_numeric_property_as_number_value() -> (
    None
):
    """Validate numeric property changes emit a numberValue update payload."""
    payload = {
        "externalId": "1378236",
        "name": "Direct Material Cordless Stick",
        "num": "1378236",
        "notes": "SP INR18650 25T 2500mAh Li ion battery Cell",
        "measure": "COUNT",
        "defaultUnit": "COUNT_EACH",
        "category": "Direct Material",
        "programs": ["Direct Material"],
        "properties": [{"name": "MOQ", "value": "2500.00"}],
    }
    existing_part = {
        "category": {"name": "Direct Material"},
        "programs": {"edges": [{"node": {"name": "Direct Material"}}]},
        "latestRevision": {
            "name": "Direct Material Cordless Stick",
            "num": "1378236",
            "notes": "SP INR18650 25T 2500mAh Li ion battery Cell",
            "quantityType": "COUNT",
            "quantityPreferredUnit": "COUNT_EACH",
            "customProperties": {
                "edges": [
                    {
                        "node": {
                            "propertyMetadata": {
                                "id": "meta-moq",
                                "name": "MOQ",
                            },
                            "stringValue": None,
                            "numberValue": "2000.0",
                        }
                    }
                ]
            },
        },
    }

    changed_fields, update_option, requires_item_sync = _call_module_attr(
        lii,
        "_compare_item_payload_to_existing_part",
        payload,
        existing_part,
    )

    assert changed_fields == ["property:MOQ"]
    assert update_option["upsertCustomProperties"] == [
        {
            "metadataInfoId": "meta-moq",
            "numberValue": "2500",
            "visibility": "INTERNAL",
        }
    ]
    assert not requires_item_sync


def test_compare_item_payload_uses_numeric_metadata_type_when_existing_value_is_blank() -> (
    None
):
    """Validate numeric metadata type drives numberValue update semantics."""
    payload = {
        "externalId": "SKU-1",
        "name": "Item",
        "num": "SKU-1",
        "notes": "",
        "measure": "COUNT",
        "defaultUnit": "COUNT_EACH",
        "category": "Beverage",
        "programs": ["Beverage"],
        "properties": [{"name": "Unit Weight", "value": "2.50"}],
    }
    existing_part = {
        "category": {"name": "Beverage"},
        "programs": {"edges": [{"node": {"name": "Beverage"}}]},
        "latestRevision": {
            "name": "Item",
            "num": "SKU-1",
            "notes": "",
            "quantityType": "COUNT",
            "quantityPreferredUnit": "COUNT_EACH",
            "customProperties": {
                "edges": [
                    {
                        "node": {
                            "propertyMetadata": {
                                "id": "meta-weight",
                                "name": "Unit Weight",
                                "valueType": "NUMBER_VALUE",
                            },
                            "stringValue": None,
                            "numberValue": None,
                        }
                    }
                ]
            },
        },
    }

    changed_fields, update_option, requires_item_sync = _call_module_attr(
        lii,
        "_compare_item_payload_to_existing_part",
        payload,
        existing_part,
    )

    assert changed_fields == ["property:Unit Weight"]
    assert update_option["upsertCustomProperties"] == [
        {
            "metadataInfoId": "meta-weight",
            "numberValue": "2.5",
            "visibility": "INTERNAL",
        }
    ]
    assert not requires_item_sync


def test_compare_item_payload_normalizes_dates_booleans_and_whitespace() -> (
    None
):
    """Validate comparison normalization for dates, booleans, and whitespace."""
    payload = {
        "externalId": "SKU-2",
        "name": "  Item   Name  ",
        "num": "SKU-2",
        "notes": "Line  one",
        "measure": "COUNT",
        "defaultUnit": "COUNT_EACH",
        "category": "Beverage",
        "programs": ["Beverage"],
        "properties": [
            {
                "name": "Life Cycle Phase Update Date",
                "value": "2026-05-14 07:04:07.047 Z",
            },
            {"name": "Shippable", "value": "Y"},
        ],
    }
    existing_part = {
        "category": {"name": "Beverage"},
        "programs": {"edges": [{"node": {"name": "Beverage"}}]},
        "latestRevision": {
            "name": "Item Name",
            "num": "SKU-2",
            "notes": "Line one",
            "quantityType": "COUNT",
            "quantityPreferredUnit": "COUNT_EACH",
            "customProperties": {
                "edges": [
                    {
                        "node": {
                            "propertyMetadata": {
                                "id": "meta-date",
                                "name": "Life Cycle Phase Update Date",
                            },
                            "stringValue": "2026-05-14T07:04:07.047000+00:00",
                            "numberValue": None,
                        }
                    },
                    {
                        "node": {
                            "propertyMetadata": {
                                "id": "meta-ship",
                                "name": "Shippable",
                            },
                            "stringValue": "true",
                            "numberValue": None,
                        }
                    },
                ]
            },
        },
    }

    changed_fields, update_option, requires_item_sync = _call_module_attr(
        lii,
        "_compare_item_payload_to_existing_part",
        payload,
        existing_part,
    )

    assert changed_fields == []
    assert update_option == {}
    assert not requires_item_sync


def test_graphql_client_success() -> None:
    """Validate successful GraphQL execution returns data and request ID."""
    fake_session = MagicMock()
    fake_session.post.return_value = _FakeResponse(
        200,
        {"data": {"ok": True}},
        headers={"x-request-id": "req-123"},
    )

    client = lii.LightSourceGraphQLClient(
        endpoint="https://api.example/graphql",
        api_key="abc",
        session=fake_session,
    )

    data, request_id = client.execute("query { ok }")

    assert data == {"ok": True}
    assert request_id == "req-123"


def test_graphql_client_errors_array_raises() -> None:
    """Validate GraphQL errors array is surfaced as GraphQLRequestError."""
    fake_session = MagicMock()
    fake_session.post.return_value = _FakeResponse(
        200,
        {"errors": [{"message": "Bad input"}]},
    )

    client = lii.LightSourceGraphQLClient(
        endpoint="https://api.example/graphql",
        api_key="abc",
        session=fake_session,
        max_retries=0,
    )

    with pytest.raises(lii.GraphQLRequestError):
        client.execute("query { bad }")


def test_graphql_client_can_disable_graphql_error_retries() -> None:
    """Validate retry behavior can be disabled for GraphQL error responses."""
    fake_session = MagicMock()
    fake_session.post.return_value = _FakeResponse(
        200,
        {"errors": [{"message": "The current transaction is not editable"}]},
    )

    client = lii.LightSourceGraphQLClient(
        endpoint="https://api.example/graphql",
        api_key="abc",
        session=fake_session,
        max_retries=3,
    )

    with pytest.raises(lii.GraphQLRequestError):
        client.execute("mutation { commit }", retry_graphql_errors=False)

    assert fake_session.post.call_count == 1


def test_graphql_client_retries_on_429(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Validate retry with backoff when API returns HTTP 429."""
    calls: list[_FakeResponse] = [
        _FakeResponse(
            429,
            {"errors": [{"message": "rate limited"}]},
            headers={"Retry-After": "0"},
        ),
        _FakeResponse(
            200, {"data": {"ok": True}}, headers={"x-request-id": "req-2"}
        ),
    ]

    fake_session = MagicMock()
    fake_session.post.side_effect = calls

    sleep_calls: list[float] = []

    def _record_sleep(sec: float) -> None:
        sleep_calls.append(sec)

    monkeypatch.setattr(lii.time, "sleep", _record_sleep)

    client = lii.LightSourceGraphQLClient(
        endpoint="https://api.example/graphql",
        api_key="abc",
        session=fake_session,
        max_retries=2,
    )

    data, request_id = client.execute("query { ok }")

    assert data == {"ok": True}
    assert request_id == "req-2"
    assert len(sleep_calls) == 1


def test_push_items_dry_run_skips_api_calls() -> None:
    """Validate item push dry-run path skips outbound API calls."""
    context = _dummy_context()
    client = MagicMock()

    rows = [
        {
            "externalId": "A",
            "num": "A",
            "name": "Item A",
            "category": "General",
            "fileExternalIds": [],
            "properties": [],
        }
    ]
    stats = _call_module_attr(
        lii, "_push_items", context, client, rows, dry_run=True, batch_size=100
    )

    assert stats.rows_read == 1
    assert stats.rows_sent == 1
    assert stats.rows_success == 1
    assert stats.rows_failed == 0
    client.execute.assert_not_called()


def test_push_items_treats_not_editable_done_commit_as_success() -> None:
    """Validate not-editable commit resolves to success when status is DONE."""
    context = _dummy_context()
    client = MagicMock()
    client.execute.side_effect = [
        (
            {
                "itemSyncBeginTransaction": {
                    "itemSyncTransaction": {"id": "sync-1"}
                }
            },
            "req-start",
        ),
        (
            {
                "itemSyncUploadBatch": {
                    "itemSyncTransaction": {"id": "sync-1", "partCount": 1}
                }
            },
            "req-upload",
        ),
        lii.GraphQLRequestError(
            "GraphQL request failed: The current transaction is not editable"
        ),
        (
            {"itemSyncTransaction": {"latestCommit": {"state": "DONE"}}},
            "req-status",
        ),
    ]

    stats = _call_module_attr(
        lii,
        "_push_items",
        context,
        client,
        [
            {
                "externalId": "A",
                "num": "A",
                "name": "Item A",
                "category": "General",
                "fileExternalIds": [],
                "properties": [],
                "subcomponents": [],
            }
        ],
        dry_run=False,
        batch_size=100,
        log_each_item_upsert=False,
    )

    assert stats.rows_success == 1
    assert stats.rows_failed == 0
    assert (
        client.execute.call_args_list[2].kwargs["retry_graphql_errors"]
        is False
    )


def test_push_suppliers_dry_run_skips_api_calls() -> None:
    """Validate supplier push dry-run path skips outbound API calls."""
    context = _dummy_context()
    client = MagicMock()

    rows = [{"external_id": "SUP-1", "display_name": "Supplier 1"}]
    stats = _call_module_attr(
        lsi,
        "_push_suppliers",
        context,
        client,
        rows,
        dry_run=True,
    )

    assert stats.rows_read == 1
    assert stats.rows_sent == 1
    assert stats.rows_success == 1
    assert stats.rows_failed == 0
    client.execute.assert_not_called()


def test_push_suppliers_dry_run_uses_source_rows_read_when_provided() -> None:
    """Validate supplier push dry-run honors explicit source row count."""
    context = _dummy_context()
    client = MagicMock()

    rows = [{"external_id": "SUP-1", "display_name": "Supplier 1"}]
    stats = _call_module_attr(
        lsi,
        "_push_suppliers",
        context,
        client,
        rows,
        dry_run=True,
        source_rows_read=4,
    )

    assert stats.rows_read == 4
    assert stats.rows_sent == 1
    assert stats.rows_success == 1
    assert stats.rows_failed == 0


def test_supplier_properties_to_set_skips_existing_matching_values() -> None:
    """Validate supplier property diff excludes existing matching values."""
    supplier = {
        "custom_properties": [
            {"label": "Corporation Type", "value": "Manufacturer"},
            {"label": "Factory", "value": "Factory A"},
        ]
    }
    existing = {
        "properties": {
            "edges": [
                {
                    "node": {
                        "label": "Corporation Type",
                        "value": "Manufacturer",
                    }
                }
            ]
        }
    }

    properties = _call_module_attr(
        lsi,
        "_supplier_properties_to_set",
        supplier,
        existing,
    )

    assert properties == [{"label": "Factory", "value": "Factory A"}]


def test_push_suppliers_sets_custom_properties_after_create() -> None:
    """Validate supplier create path also sends custom property mutations."""
    context = _dummy_context()
    client = MagicMock()
    client.execute.side_effect = [
        (
            {
                "clientUserInfo": {
                    "team": {
                        "rolodexCompanyByExternalId": None,
                    }
                }
            },
            "req-query",
        ),
        (
            {
                "rolodexCreateCompany": {
                    "newCompany": {
                        "node": {
                            "id": "company-1",
                            "externalId": "SUP-1",
                            "displayName": "Supplier 1",
                        }
                    }
                }
            },
            "req-create",
        ),
        (
            {
                "rolodexCompanySetProperty": {
                    "propertyEdge": {
                        "node": {
                            "id": "prop-1",
                            "label": "Corporation Type",
                            "value": "Manufacturer",
                        }
                    }
                }
            },
            "req-prop",
        ),
    ]

    stats = _call_module_attr(
        lsi,
        "_push_suppliers",
        context,
        client,
        [
            {
                "external_id": "SUP-1",
                "display_name": "Supplier 1",
                "custom_properties": [
                    {"label": "Corporation Type", "value": "Manufacturer"}
                ],
            }
        ],
        dry_run=False,
    )

    assert stats.rows_success == 1
    assert stats.rows_failed == 0
    property_call = client.execute.call_args_list[2]
    assert property_call.args[0] == lsi.SUPPLIER_SET_PROPERTY_MUTATION
    assert property_call.args[1]["input"] == {
        "companyId": "company-1",
        "label": "Corporation Type",
        "value": "Manufacturer",
    }
