"""Targeted coverage tests for APAC LightSource resource modules."""

from __future__ import annotations

import io
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional
from unittest.mock import MagicMock, patch

import pytest
import requests

from sharkninja.apac_supply_chain.resources import (
    etl,
)
from sharkninja.apac_supply_chain.resources import (
    lightsource_cbom_graphql as lcg,
)
from sharkninja.apac_supply_chain.resources import (
    lightsource_item_graphql as lig,
)
from sharkninja.apac_supply_chain.resources import (
    lightsource_supplier_graphql as lsg,
)
from sharkninja.apac_supply_chain.resources import lightsource_util as lsu
from sharkninja.apac_supply_chain.resources import utils_sharepoint as usp


def _call_private(obj: Any, name: str, *args: Any, **kwargs: Any) -> Any:
    """Call private helpers by name to preserve strict lint settings."""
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


def test_utils_sharepoint_retry_and_wrappers() -> None:
    """Cover retry branches, wrappers, and recursive traversal error handling."""

    @usp.retry_on_transient_errors(max_retries=2, base_delay=0)
    def non_retryable() -> None:
        """Raise a non-retriable HTTP status to assert passthrough behavior."""
        err = requests.HTTPError("bad request")
        err.response = SimpleNamespace(status_code=400)
        raise err

    with pytest.raises(requests.HTTPError):
        non_retryable()

    attempts = {"count": 0}

    @usp.retry_on_transient_errors(max_retries=2, base_delay=0)
    def always_request_error() -> None:
        """Always raise a connection error to exercise retry exhaustion."""
        attempts["count"] += 1
        raise requests.ConnectionError("network down")

    with patch.object(usp.time, "sleep") as sleep_mock:
        with pytest.raises(RuntimeError, match="Failed after 2 retries"):
            always_request_error()
    assert attempts["count"] == 2
    assert sleep_mock.call_count == 2

    class _SharePointFile:
        def download(self, stream: io.BytesIO) -> "_SharePointFile":
            """Write a fixed payload into the stream and return self."""
            stream.write(b"abc")
            return self

        def execute_query(self) -> "_SharePointFile":
            """Mirror Office365 query execution chaining by returning self."""
            return self

    stream = usp.download_sharepoint_file(_SharePointFile())
    assert stream.read() == b"abc"

    root = object()
    child = object()
    call_state = {"files": 0, "folders": 0}

    def _files_side_effect(_folder: Any) -> list[str]:
        """Simulate one transient file listing failure then success."""
        call_state["files"] += 1
        if call_state["files"] == 1:
            raise RuntimeError("files fail")
        return ["child-file"]

    def _folders_side_effect(_folder: Any) -> list[Any]:
        """Simulate one successful subfolder read then a failure."""
        call_state["folders"] += 1
        if call_state["folders"] == 1:
            return [child]
        raise RuntimeError("folders fail")

    with patch.object(
        usp,
        "get_sharepoint_files",
        side_effect=_files_side_effect,
    ), patch.object(
        usp,
        "get_sharepoint_folders",
        side_effect=_folders_side_effect,
    ):
        assert usp.get_sharepoint_files_recursive(root) == ["child-file"]


def test_lightsource_util_sync_and_graphql_branches() -> None:
    """Cover sync helper branches and GraphQL error/retry paths."""

    failing_ops = lsu.SyncRecordOperations(
        get_record_key=lambda payload: str(payload["id"]),
        build_source_payload=lambda _: (_ for _ in ()).throw(
            ValueError("bad")
        ),
        search_record=lambda _: None,
        build_target_payload=lambda _: {},
        create_record=lambda _: None,
        update_record=lambda *_: None,
    )
    assert (
        _call_private(lsu, "_safe_record_key", {"id": "x"}, failing_ops)
        == "<unknown>"
    )

    inserted_ops = lsu.SyncRecordOperations(
        get_record_key=lambda payload: str(payload["id"]),
        build_source_payload=lambda row: {"id": row["id"], "value": row["id"]},
        search_record=lambda _: None,
        build_target_payload=lambda _: {},
        create_record=lambda _: None,
        update_record=lambda *_: None,
    )
    assert (
        _call_private(lsu, "_sync_single_record", {"id": "new"}, inserted_ops)
        == "inserted"
    )

    skipped_ops = lsu.SyncRecordOperations(
        get_record_key=lambda payload: str(payload["id"]),
        build_source_payload=lambda row: {"id": row["id"], "value": "same"},
        search_record=lambda _: {"id": "same", "value": "same"},
        build_target_payload=lambda row: {
            "id": row["id"],
            "value": row["value"],
        },
        create_record=lambda _: None,
        update_record=lambda *_: None,
    )
    assert (
        _call_private(lsu, "_sync_single_record", {"id": "same"}, skipped_ops)
        == "skipped"
    )

    updated_ops = lsu.SyncRecordOperations(
        get_record_key=lambda payload: str(payload["id"]),
        build_source_payload=lambda row: {"id": row["id"], "value": "new"},
        search_record=lambda _: {"id": "old", "value": "old"},
        build_target_payload=lambda row: {
            "id": row["id"],
            "value": row["value"],
        },
        create_record=lambda _: None,
        update_record=lambda *_: None,
    )
    assert (
        _call_private(lsu, "_sync_single_record", {"id": "upd"}, updated_ops)
        == "updated"
    )

    with patch.object(lsu.time, "sleep"):
        with pytest.raises(lsu.GraphQLRequestError):
            lsu.safe_api_call(
                lambda: (_ for _ in ()).throw(ValueError("boom")), 1
            )

    session = MagicMock()
    session.post.side_effect = [
        _FakeResponse(500, {"data": {}}),
        _FakeResponse(
            200, {"data": {"ok": True}}, headers={"x-request-id": "rid-1"}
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
        data, request_id = client.execute("query { ok }")
    assert data == {"ok": True}
    assert request_id == "rid-1"

    graphql_error_session = MagicMock()
    graphql_error_session.post.return_value = _FakeResponse(
        200,
        {"errors": [{"message": "bad gql"}]},
    )
    gql_client = lsu.LightSourceGraphQLClient(
        endpoint="lightsource.ai",
        api_key="secret",
        session=graphql_error_session,
        max_retries=1,
        backoff_seconds=0,
    )
    with pytest.raises(lsu.GraphQLRequestError, match="bad gql"):
        gql_client.execute("query { bad }", retry_graphql_errors=False)


def test_item_graphql_transaction_helpers_and_extractors() -> None:
    """Cover item GraphQL transaction helper methods and extractors."""
    mock_client = MagicMock()
    with patch.object(
        lig, "LightSourceGraphQLClient", return_value=mock_client
    ):
        wrapper = lig.LightSourceItemGraphQL(api_url="https://example/graphql")

    with patch.object(
        wrapper,
        "execute_query",
        MagicMock(
            return_value=(
                {
                    "itemSyncBeginTransaction": {
                        "itemSyncTransaction": {"id": "sync-1"}
                    }
                },
                "rid-1",
            )
        ),
    ):
        sync_id, rid = wrapper.begin_item_sync_transaction()
    assert sync_id == "sync-1"
    assert rid == "rid-1"

    with patch.object(
        wrapper,
        "execute_query",
        MagicMock(return_value=({"ok": True}, "rid-2")),
    ):
        assert wrapper.upload_item_sync_batch(
            "s1", [{"externalId": "x"}], True
        )[0] == {"ok": True}
        assert wrapper.commit_item_sync_transaction("s1")[0] == {"ok": True}
        assert wrapper.update_parts([{"id": "x"}])[0] == {"ok": True}
        assert wrapper.get_item_sync_transaction_status("s1")[0] == {
            "ok": True
        }

    props = _call_private(
        wrapper,
        "_extract_properties",
        {
            "latestRevision": {
                "customProperties": {
                    "edges": [
                        {
                            "node": {
                                "propertyMetadata": {"name": "MOQ"},
                                "stringValue": None,
                                "numberValue": 12,
                            }
                        }
                    ]
                }
            }
        },
    )
    assert props == [{"name": "MOQ", "value": "12"}]

    subs = _call_private(
        wrapper,
        "_extract_subcomponents",
        {
            "latestRevision": {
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
                }
            }
        },
    )
    assert subs == [{"subcomponentExternalId": "CHILD-1", "quantity": "2"}]


def test_cbom_graphql_search_and_detail_pagination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover CBOM GraphQL pagination helpers."""
    mock_client = MagicMock()
    monkeypatch.setenv("LS_API_KEY", "test-api-key")
    with patch.object(
        lcg, "LightSourceGraphQLClient", return_value=mock_client
    ) as mock_client_constructor, patch.object(
        lcg.os,
        "getenv",
        side_effect=lambda key, default=None: (
            "test-api-key" if key == "LS_API_KEY" else default
        ),
    ):
        wrapper = lcg.LightSourceCbomGraphQL(api_url="https://example/graphql")
    assert (
        mock_client_constructor.call_args.kwargs["api_key"] == "test-api-key"
    )

    search_response_mock = MagicMock(
        side_effect=[
            (
                {
                    "partSearch": {
                        "pageInfo": {
                            "hasNextPage": True,
                            "endCursor": "cursor-1",
                        },
                        "edges": [
                            {
                                "node": {
                                    "id": "p1",
                                    "externalId": "ROOT-1",
                                }
                            }
                        ],
                    }
                },
                "rid-1",
            ),
            (
                {
                    "partSearch": {
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "edges": [
                            {
                                "node": {
                                    "id": "p2",
                                    "externalId": "ROOT-2",
                                }
                            }
                        ],
                    }
                },
                "rid-2",
            ),
        ]
    )
    with patch.object(
        wrapper,
        "execute_query",
        search_response_mock,
    ):
        parts = wrapper.search_bom_parent_parts(
            lcg.CbomParentSearchParams(
                query="",
                page_size=1,
                show_archived=False,
                with_subcomponents_only=True,
            )
        )
    assert [part["id"] for part in parts] == ["p1", "p2"]
    assert search_response_mock.call_args_list[0].args[1]["orderBy"] == {
        "sort": "UPDATED_DATE",
        "direction": "DESC",
    }
    assert (
        search_response_mock.call_args_list[0].args[1]["exactMatch"] is False
    )

    limited_search_mock = MagicMock(
        return_value=(
            {
                "partSearch": {
                    "pageInfo": {"hasNextPage": True, "endCursor": "cursor-1"},
                    "edges": [
                        {"node": {"id": "p1", "externalId": "ROOT-1"}},
                        {"node": {"id": "p2", "externalId": "ROOT-2"}},
                    ],
                }
            },
            "rid-limited",
        )
    )
    with patch.object(wrapper, "execute_query", limited_search_mock):
        limited_parts = wrapper.search_bom_parent_parts(
            lcg.CbomParentSearchParams(
                query="",
                page_size=200,
                show_archived=False,
                with_subcomponents_only=True,
                max_results=1,
            )
        )
    assert [part["id"] for part in limited_parts] == ["p1"]
    assert limited_search_mock.call_args.args[1]["first"] == 200

    with patch.object(
        wrapper,
        "execute_query",
        MagicMock(return_value=({"partSearch": {"totalCount": 123}}, "rid")),
    ) as count_mock:
        assert (
            wrapper.count_bom_parent_parts(
                query="",
                show_archived=False,
                with_subcomponents_only=True,
            )
            == 123
        )
    assert count_mock.call_args.args[1]["withSubcomponentsOnly"] is True

    completed_parent_search_mock = MagicMock(
        return_value=(
            {
                "partSearch": {
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                    "edges": [
                        {
                            "node": {
                                "id": "p1",
                                "externalId": "ROOT-1",
                                "latestRevision": {
                                    "lastUpdated": "2026-01-02T00:00:00Z"
                                },
                            }
                        },
                        {
                            "node": {
                                "id": "p2",
                                "externalId": "ROOT-2",
                                "latestRevision": {
                                    "lastUpdated": "2026-01-03T00:00:00Z"
                                },
                            }
                        },
                    ],
                }
            },
            "rid-completed",
        )
    )
    with patch.object(wrapper, "execute_query", completed_parent_search_mock):
        unprocessed_parts = wrapper.search_bom_parent_parts(
            lcg.CbomParentSearchParams(
                query="",
                page_size=200,
                show_archived=False,
                with_subcomponents_only=True,
                completed_parent_states={
                    "p1": datetime(2026, 1, 2, tzinfo=timezone.utc)
                },
            )
        )
    assert [part["id"] for part in unprocessed_parts] == ["p2"]

    page_sizes = lcg.LightSourceCbomPageSizes(
        revision_page_size=2,
        custom_property_page_size=2,
        subcomponent_page_size=2,
        hierarchy_page_size=2,
    )
    with patch.object(
        wrapper,
        "execute_query",
        MagicMock(
            side_effect=[
                (
                    {
                        "part": {
                            "id": "p1",
                            "externalId": "ROOT-1",
                            "archived": False,
                            "latestRevision": {"id": "r2"},
                            "revisions": {
                                "pageInfo": {
                                    "hasPreviousPage": True,
                                    "startCursor": "rev-cursor",
                                },
                                "edges": [{"node": {"id": "r2"}}],
                            },
                        }
                    },
                    "rid-3",
                ),
                (
                    {
                        "part": {
                            "id": "p1",
                            "externalId": "ROOT-1",
                            "archived": False,
                            "latestRevision": {"id": "r2"},
                            "revisions": {
                                "pageInfo": {
                                    "hasPreviousPage": False,
                                    "startCursor": None,
                                },
                                "edges": [{"node": {"id": "r1"}}],
                            },
                        }
                    },
                    "rid-4",
                ),
                (
                    {"partRevision": {"id": "r1", "part": {"id": "p1"}}},
                    "rid-5",
                ),
                (
                    {
                        "partRevision": {
                            "customProperties": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                            }
                        }
                    },
                    "rid-6",
                ),
                (
                    {
                        "partRevision": {
                            "activeSubcomponents": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                            }
                        }
                    },
                    "rid-7",
                ),
                (
                    {
                        "partRevision": {
                            "hierarchicalSubcomponentEntries": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                            }
                        }
                    },
                    "rid-8",
                ),
                (
                    {
                        "partRevision": {
                            "activeMaterials": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                            }
                        }
                    },
                    "rid-8a",
                ),
                (
                    {
                        "partRevision": {
                            "activeSubcomponentsWeightedTreeNodes": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                                "totalCount": 0,
                            }
                        }
                    },
                    "rid-8b",
                ),
                (
                    {"partRevision": {"id": "r2", "part": {"id": "p1"}}},
                    "rid-9",
                ),
                (
                    {
                        "partRevision": {
                            "customProperties": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                            }
                        }
                    },
                    "rid-10",
                ),
                (
                    {
                        "partRevision": {
                            "activeSubcomponents": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                            }
                        }
                    },
                    "rid-11",
                ),
                (
                    {
                        "partRevision": {
                            "hierarchicalSubcomponentEntries": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                            }
                        }
                    },
                    "rid-12",
                ),
                (
                    {
                        "partRevision": {
                            "activeMaterials": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                            }
                        }
                    },
                    "rid-12a",
                ),
                (
                    {
                        "partRevision": {
                            "activeSubcomponentsWeightedTreeNodes": {
                                "pageInfo": {
                                    "hasNextPage": False,
                                    "endCursor": None,
                                },
                                "edges": [],
                                "totalCount": 0,
                            }
                        }
                    },
                    "rid-12b",
                ),
            ]
        ),
    ):
        part_graph = wrapper.fetch_part_graph("p1", page_sizes)

    assert part_graph["id"] == "p1"
    assert [revision.get("id") for revision in part_graph["revisions"]] == [
        "r1",
        "r2",
    ]


def test_supplier_graphql_update_create_and_contact_paths() -> None:
    """Cover supplier GraphQL create/update and contact/property upsert branches."""
    mock_client = MagicMock()
    with patch.object(
        lsg, "LightSourceGraphQLClient", return_value=mock_client
    ):
        wrapper = lsg.LightSourceSupplierGraphQL(
            api_url="https://example/graphql"
        )

    with patch.object(
        wrapper, "execute_query", MagicMock(return_value=({"ok": True}, "rid"))
    ):
        pass
    existing = {
        "knownProperties": [
            {"knownPropertyVariant": "WEBSITE", "value": "old"}
        ],
        "properties": {
            "edges": [{"node": {"label": "Category", "value": "Old"}}]
        },
        "searchContacts": {
            "edges": [
                {
                    "node": {
                        "id": "c1",
                        "displayName": "Alice",
                        "email": "alice@example.com",
                        "phone": "123",
                        "title": "Mgr",
                    }
                }
            ]
        },
    }

    with patch.object(
        wrapper, "set_supplier_property", MagicMock()
    ) as set_prop_mock:
        with patch.object(
            wrapper,
            "create_supplier_contact",
            MagicMock(),
        ) as create_contact_mock:
            with patch.object(
                wrapper,
                "update_supplier_contact",
                MagicMock(),
            ) as update_contact_mock:
                _call_private(
                    wrapper,
                    "_set_supplier_property_if_needed",
                    "company-1",
                    {"known_property_variant": "WEBSITE", "value": "old"},
                    existing,
                )
                set_prop_mock.assert_not_called()

                _call_private(
                    wrapper,
                    "_set_supplier_property_if_needed",
                    "company-1",
                    {"known_property_variant": "WEBSITE", "value": "new"},
                    existing,
                )
                set_prop_mock.assert_called_once()

                _call_private(
                    wrapper,
                    "_upsert_supplier_contact",
                    "company-1",
                    {
                        "display_name": "Alice",
                        "email": "alice@example.com",
                        "phone": "123",
                        "title": "Director",
                    },
                    existing,
                )
                update_contact_mock.assert_called_once()

                _call_private(
                    wrapper,
                    "_upsert_supplier_contact",
                    "company-1",
                    {"display_name": "Bob", "email": "bob@example.com"},
                    existing,
                )
                create_contact_mock.assert_called_once()

    payload = {
        "display_name": "Supplier X",
        "external_id": "SUP-1",
        "known_properties": [],
        "custom_properties": [],
        "contacts": [],
    }

    with patch.object(
        wrapper, "_sync_supplier_details", MagicMock()
    ) as sync_details_mock:
        with patch.object(
            wrapper,
            "execute_query",
            MagicMock(
                side_effect=[
                    ({"rolodexUpdateCompany": {"ok": True}}, "rid-u"),
                    (
                        {
                            "rolodexCreateCompany": {
                                "newCompany": {"node": {"id": "company-2"}}
                            }
                        },
                        "rid-c",
                    ),
                ]
            ),
        ):
            wrapper.update_supplier("company-1", payload)
            wrapper.create_supplier(payload)
    assert sync_details_mock.call_count == 2


def test_etl_resource_get_client_branches() -> None:
    """Cover SFTP Resource success and authentication failure paths."""
    transport = MagicMock()
    sftp_client = MagicMock()
    with patch.object(
        etl.paramiko, "Transport", return_value=transport
    ), patch.object(
        etl.paramiko.SFTPClient,
        "from_transport",
        return_value=sftp_client,
    ):
        resource = etl.Resource(host="example.com", username="u", password="p")
        assert resource.get_client() is sftp_client
        transport.connect.assert_called_once_with(username="u", password="p")

    with patch.object(
        etl.paramiko,
        "Transport",
        side_effect=etl.paramiko.AuthenticationException("bad creds"),
    ):
        resource = etl.Resource(host="example.com", username="u", password="p")
        with pytest.raises(ValueError, match="authentication failed"):
            resource.get_client()

    with patch.object(
        etl.paramiko,
        "Transport",
        side_effect=OSError("host unreachable"),
    ), patch.object(etl.time, "sleep") as sleep_mock:
        resource = etl.Resource(host="example.com", username="u", password="p")
        with pytest.raises(OSError, match="host unreachable"):
            resource.get_client()
        assert sleep_mock.call_count == 2


def test_lightsource_util_state_and_metadata_helpers() -> None:
    """Cover current state-table helpers and result metadata construction."""
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value = cursor
    cursor.fetchone.return_value = [None]

    _call_private(lsu, "_ensure_state_table", conn)
    assert cursor.execute.called

    cursor.execute.reset_mock()
    cursor.fetchone.return_value = ["2026-01-01T00:00:00Z"]
    state_ts = _call_private(lsu, "_get_state_timestamp", conn, "supplier")
    assert state_ts and state_ts.isoformat().startswith("2026-01-01")

    cursor.execute.reset_mock()
    _call_private(
        lsu,
        "_upsert_state_timestamp",
        conn,
        "supplier",
        datetime(2026, 1, 1, tzinfo=timezone.utc),
        "run-1",
    )
    assert cursor.execute.called

    sync_stats = lsu.SyncDecisionStats(
        processed=5,
        inserted=1,
        updated=2,
        skipped=1,
        failed=1,
    )
    result = lsu.build_sync_materialize_result(
        sql_path=Path("supplier.sql"),
        sync_stats=sync_stats,
        duration_seconds=1.23,
        dry_run=False,
    )
    metadata = result.metadata or {}
    assert metadata["records_processed"] == 5
    assert metadata["inserted_count"] == 1
    assert metadata["failed_count"] == 1
    assert metadata["dry_run"] == "False"

    configured: Optional[datetime] = _call_private(
        lsu,
        "_get_effective_since_ts",
        "2026-02-01T00:00:00Z",
        datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    assert configured and configured.isoformat().startswith("2026-02-01")
    fallback_state = datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert (
        _call_private(lsu, "_get_effective_since_ts", None, fallback_state)
        == fallback_state
    )


def test_lightsource_util_value_matching_and_incremental_fetch() -> None:
    """Cover value matching helpers and incremental row filtering."""
    assert _call_private(lsu, "_parse_bool_like", "YES") is True
    assert _call_private(lsu, "_parse_bool_like", "0") is False
    assert _call_private(lsu, "_parse_bool_like", "unknown") is None

    assert _call_private(lsu, "_values_match", "  true ", "1") is True
    assert (
        _call_private(
            lsu,
            "_values_match",
            "2026-01-01T00:00:00Z",
            "2026-01-01 00:00:00+00:00",
        )
        is True
    )

    existing_property = {
        "value": "1.0",
        "number_value": "1",
        "value_type": "NUMBER_VALUE",
    }
    assert (
        _call_private(lsu, "_property_values_match", "1", existing_property)
        is True
    )

    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor
    cursor.description = [("sku",), ("loaded_datetime_utc",)]
    cursor.fetchall.return_value = [
        ("A", "2026-01-01T00:00:00Z"),
        ("B", "2026-01-02T00:00:00Z"),
    ]

    with patch.object(
        lsu, "_read_sql", return_value="create table x as select 1"
    ), patch.object(
        lsu,
        "_build_source_query",
        return_value="select * from x",
    ):
        rows, latest_ts, watermark_col = _call_private(
            lsu,
            "_fetch_rows_with_incremental",
            connection,
            Path("dummy.sql"),
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            full_refresh=False,
        )

    assert watermark_col == "loaded_datetime_utc"
    assert len(rows) == 1
    assert rows[0]["sku"] == "B"
    assert latest_ts and latest_ts.isoformat().startswith("2026-01-02")
