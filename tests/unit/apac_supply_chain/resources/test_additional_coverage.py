"""Additional unit coverage for APAC resource helpers."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import requests

from dagster import MaterializeResult
from sharkninja.apac_supply_chain import light_source_constant as lsc
from sharkninja.apac_supply_chain.resources import (
    lightsource_item_graphql as lig,
)
from sharkninja.apac_supply_chain.resources import lightsource_snowflake as lsf
from sharkninja.apac_supply_chain.resources import (
    lightsource_supplier_graphql as lsg,
)
from sharkninja.apac_supply_chain.resources import lightsource_util as lsu
from sharkninja.apac_supply_chain.resources import utils_sharepoint as usp


def _call_private(obj: Any, name: str, *args: Any, **kwargs: Any) -> Any:
    """Call private helper methods by name to keep lint rules strict."""
    return getattr(obj, name)(*args, **kwargs)


class _FakeResponse:
    def __init__(
        self,
        status_code: int,
        payload: dict[str, Any],
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}

    def json(self) -> dict[str, Any]:
        """Return the configured JSON response payload."""
        return self._payload

    def raise_for_status(self) -> None:
        """Raise HTTPError for non-retriable response codes."""
        if self.status_code >= 400 and self.status_code != 429:
            raise requests.HTTPError(f"HTTP {self.status_code}")


def test_sharepoint_retry_and_recursive_listing() -> None:
    """Exercise retry wrapper and recursive SharePoint traversal."""
    calls = {"count": 0}

    @usp.retry_on_transient_errors(max_retries=2, base_delay=0)
    def flaky_download() -> str:
        calls["count"] += 1
        if calls["count"] == 1:
            response = SimpleNamespace(status_code=503)
            error = requests.HTTPError("temporary failure")
            error.response = response
            raise error
        return "ok"

    with patch.object(usp.time, "sleep") as mock_sleep:
        assert flaky_download() == "ok"
        mock_sleep.assert_called_once_with(0)

    root = MagicMock()
    child = MagicMock()
    with patch.object(
        usp,
        "get_sharepoint_files",
        MagicMock(side_effect=[["root-file"], ["child-file"]]),
    ), patch.object(
        usp,
        "get_sharepoint_folders",
        MagicMock(side_effect=[[child], []]),
    ):
        result = usp.get_sharepoint_files_recursive(root)

    assert result == ["root-file", "child-file"]


def test_lightsource_snowflake_helpers(tmp_path: Path) -> None:
    """Exercise Snowflake helper methods and state helpers."""
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor
    cursor.description = [("SKU",), ("NAME",)]
    cursor.fetchall.return_value = [("sku-1", "item-1")]

    sql_file = tmp_path / "query.sql"
    sql_file.write_text("select * from source", encoding="utf-8")

    helper = lsf.LightSourceSnowflake(connection)

    with patch.object(
        lsf, "write_pandas", return_value=(True, 1, 1, None)
    ) as mock_write_pandas:
        assert helper.write_to_snowflake(pd.DataFrame([{"a": 1}]), "tbl")[0]
        assert helper.merge_to_snowflake(
            pd.DataFrame([{"a": 1}]), "tbl", ["a"]
        )[0]
        assert helper.write_to_snowflake(
            pd.DataFrame([{"a": 1}]),
            "DB.SCHEMA.TBL",
        )[0]

    assert any(
        call.args and call.args[0] == 'USE DATABASE "DB"'
        for call in cursor.execute.call_args_list
    )
    assert any(
        call.args and call.args[0] == 'USE SCHEMA "SCHEMA"'
        for call in cursor.execute.call_args_list
    )
    assert any(
        len(call.args) >= 3
        and call.args[0] is connection
        and call.args[2] == "TBL"
        and call.kwargs.get("database") == "DB"
        and call.kwargs.get("schema") == "SCHEMA"
        for call in mock_write_pandas.call_args_list
    )

    df = helper.transform_payload_to_df([{"a": 1, "b": "x"}])
    assert list(df.columns) == ["a", "b"]

    executed = helper.execute_sql(sql_file)
    assert executed.to_dict(orient="records") == [
        {"SKU": "sku-1", "NAME": "item-1"}
    ]
    assert helper.fetch_data(sql_file).equals(executed)
    assert helper.convert_to_dict(pd.DataFrame([{"A": 1, "B": "x"}])) == [
        {"a": 1, "b": "x"}
    ]
    assert helper.convert_to_dict(pd.DataFrame()) == []
    assert helper.log_api_response({"ok": True}) == {"ok": True}

    with patch.object(
        helper, "write_to_snowflake", return_value=(False, 0, 0, None)
    ), pytest.raises(RuntimeError, match="Failed to load Snowflake table"):
        helper.overwrite_table(pd.DataFrame([{"a": 1}]), "FAILED_TABLE")
    assert any(
        "_loaded_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()"
        in call.args[0]
        for call in cursor.execute.call_args_list
        if call.args
    )

    with patch.object(
        helper, "write_to_snowflake", return_value=(True, 1, 1, None)
    ) as mock_incremental_write:
        helper.replace_rows_by_key(
            pd.DataFrame([{"a": "1", "b": "2"}]),
            "DB.SCHEMA.INCREMENTAL_TABLE",
            ["a"],
        )
    assert any(
        call.args
        and "CREATE TABLE IF NOT EXISTS DB.SCHEMA.INCREMENTAL_TABLE"
        in call.args[0]
        for call in cursor.execute.call_args_list
    )
    assert any(
        call.args and "DELETE FROM DB.SCHEMA.INCREMENTAL_TABLE" in call.args[0]
        for call in cursor.execute.call_args_list
    )
    assert any(
        call.args and "INSERT INTO DB.SCHEMA.INCREMENTAL_TABLE" in call.args[0]
        for call in cursor.execute.call_args_list
    )
    assert mock_incremental_write.call_count == 1

    with patch.object(helper, "write_to_snowflake") as mock_empty_write:
        helper.replace_rows_by_key(
            pd.DataFrame(columns=["a", "b"]),
            "DB.SCHEMA.INCREMENTAL_TABLE",
            ["a"],
            scope=lsf.ReplaceRowsScope(["a"], ["revision-1"]),
        )
    scoped_delete = [
        call
        for call in cursor.execute.call_args_list
        if call.args
        and call.args[0].startswith(
            "DELETE FROM DB.SCHEMA.INCREMENTAL_TABLE WHERE"
        )
    ]
    assert scoped_delete
    assert scoped_delete[-1].args[1] == ["revision-1"]
    mock_empty_write.assert_not_called()


def test_lightsource_snowflake_state_helpers() -> None:
    """Exercise CBOM parent and shared LightSource state helpers."""
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor
    helper = lsf.LightSourceSnowflake(connection)

    helper.ensure_cbom_parent_process_state_table()
    parent_completed_ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
    cursor.fetchall.return_value = [("parent-1", parent_completed_ts)]
    assert helper.get_completed_cbom_parent_states() == {
        "parent-1": parent_completed_ts
    }
    helper.upsert_cbom_parent_states(
        [
            {
                "parent_part_id": "parent-1",
                "parent_external_id": "ROOT-1",
                "latest_revision_last_updated_ts": parent_completed_ts,
            }
        ],
        "run-1",
    )
    assert any(
        call.args
        and f"CREATE TABLE IF NOT EXISTS {lsc.CBOM_PARENT_PROCESS_STATE_TABLE}"
        in call.args[0]
        for call in cursor.execute.call_args_list
    )
    assert any(
        call.args
        and f"MERGE INTO {lsc.CBOM_PARENT_PROCESS_STATE_TABLE}" in call.args[0]
        for call in cursor.execute.call_args_list
    )

    with patch.object(lsf, "_ensure_state_table") as mock_ensure, patch.object(
        lsf, "_get_state_timestamp", return_value="ts"
    ) as mock_get_ts, patch.object(
        lsf, "_upsert_state_timestamp"
    ) as mock_upsert:
        helper.ensure_state_table()
        assert helper.get_state_timestamp("supplier") == "ts"
        helper.upsert_state_timestamp("supplier", "now", "run-1")

    mock_ensure.assert_called_once_with(connection)
    mock_get_ts.assert_called_once_with(connection, "supplier")
    mock_upsert.assert_called_once_with(connection, "supplier", "now", "run-1")


def test_lightsource_util_core_helpers() -> None:
    """Exercise normalization, comparison, batching, and retry helpers."""
    normalized = lsu.normalize_data(
        {
            "b": Decimal("2.0"),
            "a": "  spaced   text  ",
            "c": datetime(2024, 1, 1, tzinfo=timezone.utc),
            "d": [3, 1, 2],
        }
    )
    assert normalized["a"] == "spaced text"
    assert normalized["b"] == "2"
    assert normalized["d"] == [1, 2, 3]

    comparison = lsu.compare_records(
        {"name": "Alpha", "count": 1},
        {"name": " Alpha ", "count": 1},
    )
    assert comparison == {"full_match": True, "mismatch_fields": []}

    mismatch = lsu.get_mismatch_payload(
        {"name": "Alpha", "count": 2}, ["count", "missing"]
    )
    assert mismatch == {"count": 2}

    assert lsu.chunk_data([{"id": 1}, {"id": 2}, {"id": 3}], 2) == [
        [{"id": 1}, {"id": 2}],
        [{"id": 3}],
    ]
    with pytest.raises(ValueError):
        lsu.chunk_data([], 0)

    attempts = {"count": 0}

    def flaky_call() -> str:
        attempts["count"] += 1
        if attempts["count"] < 2:
            raise ValueError("try again")
        return "done"

    with patch.object(lsu.time, "sleep") as mock_sleep:
        assert lsu.safe_api_call(flaky_call, 1, backoff_seconds=0) == "done"
        mock_sleep.assert_called_once_with(0)

    result = lsu.build_sync_materialize_result(
        sql_path=Path("query.sql"),
        sync_stats=lsu.SyncDecisionStats(
            processed=3,
            inserted=1,
            updated=1,
            skipped=1,
            failed=0,
        ),
        duration_seconds=1.5,
        dry_run=True,
    )
    assert isinstance(result, MaterializeResult)
    assert result.metadata is not None
    assert result.metadata["records_processed"] == 3
    assert result.metadata["dry_run"] == "True"


def test_lightsource_util_parsing_and_extraction_helpers(
    tmp_path: Path,
) -> None:
    """Exercise parsing helpers and GraphQL endpoint normalization."""
    mapping_file = tmp_path / "mapping.properties"
    mapping_file.write_text(
        "\n".join(["# comment", "first=MOQ", "Unit Weight", "first=MOQ"]),
        encoding="utf-8",
    )
    assert _call_private(
        lsu, "_load_custom_property_columns", mapping_file, ["Fallback"]
    ) == [
        "MOQ",
        "Unit Weight",
    ]
    assert _call_private(
        lsu,
        "_load_custom_property_columns",
        tmp_path / "missing.properties",
        ["Fallback"],
    ) == ["Fallback"]
    assert _call_private(lsu, "_parse_json_like", '{"a": 1}') == {"a": 1}
    assert _call_private(lsu, "_parse_json_like", [1, 2]) == [1, 2]
    assert _call_private(lsu, "_parse_json_like", " ") is None
    assert _call_private(lsu, "_parse_json_like", "not-json") is None

    part_node = {
        "latestRevision": {
            "customProperties": {
                "edges": [
                    {
                        "node": {
                            "propertyMetadata": {
                                "id": "meta-1",
                                "name": "MOQ",
                                "valueType": "NUMBER_VALUE",
                            },
                            "stringValue": None,
                            "numberValue": "12",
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
                                "part": {"externalId": "CHILD-1"}
                            },
                        }
                    }
                ]
            },
        },
        "programs": {"edges": [{"node": {"name": "Program A"}}]},
    }
    assert _call_private(lsu, "_extract_existing_properties", part_node) == [
        {"name": "MOQ", "value": "12"}
    ]
    details = _call_private(
        lsu, "_extract_existing_property_details", part_node
    )
    assert details["moq"]["metadata_id"] == "meta-1"
    assert _call_private(lsu, "_extract_existing_programs", part_node) == [
        "Program A"
    ]
    assert _call_private(
        lsu, "_extract_existing_subcomponents", part_node
    ) == [{"subcomponentExternalId": "CHILD-1", "quantity": "2"}]
    assert _call_private(
        lsu, "_build_custom_property_update", "meta-1", "15", details["moq"]
    ) == {
        "metadataInfoId": "meta-1",
        "visibility": "INTERNAL",
        "numberValue": "15",
    }
    assert _call_private(lsu, "_parse_retry_after", "2.5") == 2.5
    assert _call_private(
        lsu, "_normalize_graphql_endpoint", "lightsource.ai"
    ) == ("https://api.lightsource.ai/graphql")
    assert (
        _call_private(
            lsu, "_normalize_graphql_endpoint", "https://example.com/graphql"
        )
        == "https://example.com/graphql"
    )


def test_lightsource_util_graphql_client_and_sync_loop() -> None:
    """Exercise GraphQL client retries and the generic sync loop."""
    session = MagicMock()
    session.post.side_effect = [
        _FakeResponse(
            429,
            {"data": {}},
            headers={"Retry-After": "0", "x-request-id": "rid-1"},
        ),
        _FakeResponse(
            200, {"data": {"ok": True}}, headers={"x-request-id": "rid-2"}
        ),
    ]

    client = lsu.LightSourceGraphQLClient(
        endpoint="lightsource.ai",
        api_key="secret",
        session=session,
        max_retries=1,
        backoff_seconds=0,
    )

    with patch.object(lsu.time, "sleep"):
        data, request_id = client.execute("query { ok }", {"a": 1})

    assert client.endpoint == "https://api.lightsource.ai/graphql"
    assert data == {"ok": True}
    assert request_id == "rid-2"
    assert session.post.call_args.kwargs["headers"]["Authorization"] == (
        "Bearer secret"
    )

    with pytest.raises(TypeError):
        lsu.LightSourceGraphQLClient(
            endpoint="lightsource.ai",
            api_key="secret",
            unknown_option=True,
        )

    context = SimpleNamespace(log=MagicMock())
    records = [
        {"id": "insert"},
        {"id": "skip"},
        {"id": "update"},
        {"id": "fail"},
    ]

    def build_source_payload(record: dict[str, Any]) -> dict[str, Any]:
        if record["id"] == "fail":
            raise ValueError("bad record")
        return {"id": record["id"], "value": record["id"]}

    def search_record(record_key: str) -> dict[str, Any] | None:
        if record_key == "insert":
            return None
        if record_key == "skip":
            return {"id": "skip", "value": "skip"}
        if record_key == "update":
            return {"id": "existing", "value": "old"}
        raise ValueError("lookup failed")

    create_calls: list[dict[str, Any]] = []
    update_calls: list[dict[str, Any]] = []

    def _create_record(payload: dict[str, Any]) -> None:
        """Collect create payloads for assertions."""
        create_calls.append(payload)

    def _update_record(
        record_key: str,
        target_record: dict[str, Any],
        source_payload: dict[str, Any],
        mismatch_payload: dict[str, Any],
    ) -> None:
        update_calls.append(
            {
                "record_key": record_key,
                "target_record": target_record,
                "source_payload": source_payload,
                "mismatch_payload": mismatch_payload,
            }
        )

    ops = lsu.SyncRecordOperations(
        get_record_key=lambda payload: str(payload["id"]),
        build_source_payload=build_source_payload,
        search_record=search_record,
        build_target_payload=dict,
        create_record=_create_record,
        update_record=_update_record,
    )

    stats = lsu.sync_lightsource_records(
        context=context,
        entity_name="supplier",
        records=records,
        batch_size=2,
        operations=ops,
    )

    assert stats.processed == 4
    assert stats.inserted == 1
    assert stats.updated == 1
    assert stats.skipped == 1
    assert stats.failed == 1
    assert create_calls == [{"id": "insert", "value": "insert"}]
    assert update_calls[0]["mismatch_payload"] == {
        "id": "update",
        "value": "update",
    }


def test_lightsource_item_graphql_wrapper_methods() -> None:
    """Exercise the item GraphQL wrapper and payload helpers."""
    assert "... on FinishedItemSyncTransaction" in (
        lsc.ITEM_SYNC_COMMIT_MUTATION
    )
    assert "... on InProgressItemSyncTransaction" in (
        lsc.ITEM_SYNC_COMMIT_MUTATION
    )
    assert "... on ItemSyncValidationReport" in (lsc.ITEM_SYNC_COMMIT_MUTATION)
    assert "missingFileExternalId: externalId" in (
        lsc.ITEM_SYNC_COMMIT_MUTATION
    )
    assert "invalidPropertyExternalId: externalId" in (
        lsc.ITEM_SYNC_COMMIT_MUTATION
    )
    assert "maxBomsAllowed" in (lsc.ITEM_SYNC_COMMIT_MUTATION)
    assert "\n      created\n" not in lsc.ITEM_SYNC_COMMIT_MUTATION

    mock_client = MagicMock()
    with patch.object(
        lig, "LightSourceGraphQLClient", return_value=mock_client
    ):
        wrapper = lig.LightSourceItemGraphQL(
            api_url="https://example/graphql",
            headers={"X-Test": "1"},
            timeout_seconds=12,
            max_retries=4,
            backoff_seconds=0,
        )

    assert wrapper.client is mock_client
    assert (
        _call_private(lig, "_graphql_client_options", {}, {})
        .get("headers", {})
        .get("Content-Type")
        == "application/json"
    )

    mock_client.execute.return_value = ({"partSearch": {}}, "rid")
    assert wrapper.execute_query("query") == ({"partSearch": {}}, "rid")
    assert wrapper.execute("query") == ({"partSearch": {}}, "rid")
    assert wrapper.fetch_items({"query": "sku"}) == ({"partSearch": {}}, "rid")
    assert wrapper.parse_item_response({"partSearch": {"edges": []}}) == {
        "edges": []
    }

    with patch.object(
        wrapper,
        "fetch_items",
        MagicMock(
            return_value=(
                {
                    "partSearch": {
                        "edges": [
                            {"node": {"externalId": "SKU-1"}},
                            {"node": {"externalId": "SKU-2"}},
                        ]
                    }
                },
                "rid-2",
            )
        ),
    ):
        node, request_id = wrapper.fetch_part_by_external_id("sku-2")
        assert node == {"externalId": "SKU-2"}
        assert request_id == "rid-2"
        assert wrapper.search_item("sku-2") == {"externalId": "SKU-2"}

    payload = {
        "externalId": "SKU-1",
        "name": "Item",
        "num": "SKU-1",
        "notes": None,
        "__existing_item": {"id": "1"},
    }
    assert _call_private(wrapper, "_clean_item_payload", payload) == {
        "externalId": "SKU-1",
        "name": "Item",
        "num": "SKU-1",
    }
    merged = _call_private(
        wrapper,
        "_merge_item_payload",
        {
            "externalId": "SKU-1",
            "latestRevision": {
                "name": "Item",
                "num": "SKU-1",
                "notes": "note",
                "quantityType": "COUNT",
                "quantityPreferredUnit": "COUNT_EACH",
                "customProperties": {"edges": []},
                "activeSubcomponents": {"edges": []},
            },
            "category": {"name": "CAT"},
            "programs": {"edges": [{"node": {"name": "P1"}}]},
        },
        {"name": "New name"},
    )
    assert merged["externalId"] == "SKU-1"
    assert merged["name"] == "New name"
    assert not _call_private(
        wrapper,
        "_extract_properties",
        {"latestRevision": {"customProperties": {"edges": []}}},
    )
    assert not _call_private(
        wrapper,
        "_extract_subcomponents",
        {"latestRevision": {"activeSubcomponents": {"edges": []}}},
    )

    with patch.object(
        wrapper,
        "execute_query",
        MagicMock(return_value=({"itemSyncBeginTransaction": {}}, None)),
    ):
        with pytest.raises(lsu.GraphQLRequestError):
            wrapper.begin_item_sync_transaction()

    with patch.object(
        wrapper,
        "execute_query",
        MagicMock(
            side_effect=[
                (
                    {
                        "itemSyncBeginTransaction": {
                            "itemSyncTransaction": {"id": "sync-1"}
                        }
                    },
                    "rid-3",
                ),
                (
                    {
                        "itemSyncUploadBatch": {
                            "itemSyncTransaction": {
                                "id": "sync-1",
                                "partCount": 1,
                            }
                        }
                    },
                    "rid-4",
                ),
                (
                    {"itemSyncCommitTransaction": {"transactionId": "sync-1"}},
                    "rid-5",
                ),
            ]
        ),
    ):
        assert (
            wrapper.create_item({"externalId": "SKU-1", "name": "Item"})[0][
                "itemSyncCommitTransaction"
            ]["transactionId"]
            == "sync-1"
        )


def test_lightsource_supplier_graphql_wrapper_methods() -> None:
    """Exercise the supplier GraphQL wrapper and sync helper methods."""
    mock_client = MagicMock()
    with patch.object(
        lsg, "LightSourceGraphQLClient", return_value=mock_client
    ):
        wrapper = lsg.LightSourceSupplierGraphQL(
            api_url="https://example/graphql",
            headers={"X-Test": "1"},
            timeout_seconds=12,
            max_retries=4,
            backoff_seconds=0,
        )

    assert wrapper.client is mock_client
    mock_client.execute.return_value = ({"clientUserInfo": {}}, "rid")
    assert wrapper.execute_query("query") == ({"clientUserInfo": {}}, "rid")
    assert wrapper.execute("query") == ({"clientUserInfo": {}}, "rid")
    assert wrapper.fetch_suppliers({"externalId": "SUP-1"}) == (
        {"clientUserInfo": {}},
        "rid",
    )
    assert wrapper.parse_supplier_response(
        {"clientUserInfo": {"team": {}}}
    ) == {"team": {}}

    supplier_lookup_result = (
        {
            "clientUserInfo": {
                "team": {"rolodexCompanyByExternalId": {"id": "1"}}
            }
        },
        "rid-1",
    )
    mock_client.execute.return_value = supplier_lookup_result
    supplier, request_id = wrapper.fetch_supplier_by_external_id("SUP-1")
    assert supplier == {"id": "1"}
    assert request_id == "rid-1"
    assert wrapper.search_supplier("SUP-1") == {"id": "1"}

    assert _call_private(
        wrapper,
        "_coerce_supplier_payload",
        {"display_name": "A", "external_id": "1"},
        None,
    ) == {"display_name": "A", "external_id": "1"}
    with pytest.raises(ValueError):
        _call_private(
            wrapper, "_coerce_supplier_payload", {"display_name": "A"}, None
        )

    existing_supplier = {
        "knownProperties": [{"knownPropertyVariant": "WEBSITE", "value": "x"}],
        "properties": {"edges": []},
        "searchContacts": {"edges": []},
    }
    sync_payload = {
        "display_name": "A",
        "external_id": "1",
        "known_properties": [
            {"known_property_variant": "WEBSITE", "value": "x"}
        ],
        "custom_properties": [{"label": "Category", "value": "Cat"}],
        "contacts": [{"display_name": "B", "email": "b@example.com"}],
    }
    with patch.object(
        wrapper, "set_supplier_property", MagicMock()
    ) as set_prop_mock, patch.object(
        wrapper,
        "create_supplier_contact",
        MagicMock(),
    ) as create_contact_mock, patch.object(
        wrapper,
        "update_supplier_contact",
        MagicMock(),
    ) as update_contact_mock:
        _call_private(
            wrapper,
            "_sync_supplier_details",
            "company-1",
            sync_payload,
            existing_supplier,
        )
        set_prop_mock.assert_called_once()
        create_contact_mock.assert_called_once()
        update_contact_mock.assert_not_called()

    existing_contact = _call_private(
        wrapper,
        "_find_existing_contact",
        {"email": "b@example.com"},
        {
            "searchContacts": {
                "edges": [
                    {
                        "node": {
                            "id": "c-1",
                            "email": "b@example.com",
                            "displayName": "B",
                            "phone": "",
                            "title": "",
                        }
                    }
                ]
            }
        },
    )
    assert existing_contact is not None
    assert existing_contact["id"] == "c-1"
