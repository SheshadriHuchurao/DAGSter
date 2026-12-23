"""Targeted coverage tests for LightSource item and supplier pipelines."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, cast
from unittest.mock import MagicMock, patch

from dagster import MaterializeResult, build_op_context
from sharkninja.apac_supply_chain import light_source_constant as lsc
from sharkninja.apac_supply_chain.assets import (
    lightsource_cbom_pipeline as lcp,
)
from sharkninja.apac_supply_chain.assets import (
    lightsource_item_pipeline as lip,
)
from sharkninja.apac_supply_chain.assets import (
    lightsource_supplier_pipeline as lsp,
)
from sharkninja.apac_supply_chain.resources.lightsource_util import (
    SyncDecisionStats,
)


def _call_private(obj: Any, name: str, *args: Any, **kwargs: Any) -> Any:
    """Call a private helper by name to keep lint checks strict."""
    return getattr(obj, name)(*args, **kwargs)


def test_item_pipeline_helper_mappers_and_parsers() -> None:
    """Cover item payload parsing and helper mapping branches."""
    assert _call_private(lip, "_parse_programs", {"programs": "A,B|C"}) == [
        "A",
        "B",
        "C",
    ]
    assert _call_private(
        lip, "_parse_programs", {"programs": '["A","B"]'}
    ) == [
        "A",
        "B",
    ]

    props, provided = _call_private(
        lip,
        "_parse_item_properties",
        {"properties_json": '[{"name":"MOQ","value":"12"}]'},
    )
    assert provided is True
    assert props == [{"name": "MOQ", "value": "12"}]

    subcomponents, sub_provided = _call_private(
        lip,
        "_parse_item_subcomponents",
        {
            "subcomponents_json": (
                '[{"subcomponentExternalId":"SKU-CHILD","quantity":2}]'
            )
        },
    )
    assert sub_provided is True
    assert subcomponents == [
        {"subcomponentExternalId": "SKU-CHILD", "quantity": "2"}
    ]

    built_props, built_flag = _call_private(
        lip,
        "_build_properties_from_columns",
        {"moq": " 100 ", "unused": "x"},
        ["MOQ"],
    )
    assert built_flag is True
    assert built_props == [{"name": "MOQ", "value": "100"}]

    external_id, part_num, part_name = _call_private(
        lip, "_item_identity", {"sku": "S-1", "item_description": "Desc"}
    )
    assert (external_id, part_num, part_name) == ("S-1", "S-1", "Desc")

    mapped = lip.map_item_row_to_ls_input(
        {
            "SKU": "SKU-1",
            "ITEM_CATEGORY": "Kitchen",
            "ITEM_DESCRIPTION": "Mixer",
            "PROGRAMS": "Kitchen;Retail",
            "MOQ": "50",
        },
        custom_property_columns=["MOQ"],
        append_item_category_program=True,
    )
    assert mapped["externalId"] == "SKU-1"
    assert mapped["category"] == "Kitchen"
    assert mapped["programs"] == ["Kitchen", "Retail"]

    source_payload = _call_private(
        lip,
        "_build_item_source_payload",
        {
            "SKU": "SKU-2",
            "ITEM_DESCRIPTION": "Blender",
            "SUBCOMPONENTS_JSON": '[{"externalId":"SKU-C"}]',
        },
    )
    assert source_payload["externalId"] == "SKU-2"
    assert source_payload["subcomponents"] == [
        {"subcomponentExternalId": "SKU-C"}
    ]

    target_payload = _call_private(
        lip,
        "_build_item_target_payload",
        {
            "externalId": "SKU-3",
            "category": {"name": "Cat"},
            "programs": {"edges": [{"node": {"name": "P1"}}]},
            "latestRevision": {
                "name": "Item 3",
                "num": "SKU-3",
                "notes": "note",
                "quantityType": "COUNT",
                "quantityPreferredUnit": "COUNT_EACH",
                "customProperties": {
                    "edges": [
                        {
                            "node": {
                                "propertyMetadata": {"name": "MOQ"},
                                "stringValue": None,
                                "numberValue": 25,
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
                                    "part": {"externalId": "SKU-C"}
                                },
                            }
                        }
                    ]
                },
            },
        },
    )
    assert target_payload["properties"] == [{"name": "MOQ", "value": "25"}]
    assert target_payload["subcomponents"] == [
        {"subcomponentExternalId": "SKU-C", "quantity": "2"}
    ]


def test_item_pipeline_asset_dry_run_and_non_dry() -> None:
    """Cover both dry-run and non-dry item pipeline branches."""
    fake_snowflake = MagicMock()
    fake_conn = MagicMock()
    fake_snowflake.get_connection.return_value.__enter__.return_value = (
        fake_conn
    )

    fake_snowflake_client = MagicMock()
    fake_snowflake_client.fetch_data.return_value = object()
    fake_snowflake_client.convert_to_dict.return_value = [{"sku": "SKU-1"}]

    with patch.object(
        lip, "LightSourceSnowflake", return_value=fake_snowflake_client
    ), patch.object(
        lip,
        "LightSourceItemGraphQL",
        return_value=MagicMock(),
    ) as gql_cls, patch.object(
        lip,
        "sync_lightsource_records",
        return_value=SyncDecisionStats(processed=1, inserted=1),
    ) as sync_records:
        result = lip.lightsource_item_pipeline(
            build_op_context(op_config={"dry_run": True, "batch_size": 1}),
            fake_snowflake,
        )

    materialize_result = cast(MaterializeResult, result)
    assert materialize_result.metadata is not None
    assert materialize_result.metadata["records_processed"] == 1
    kwargs = sync_records.call_args.kwargs
    ops = kwargs["operations"]
    assert ops.create_record({"externalId": "SKU-1"}) is None
    assert gql_cls.call_count == 1

    with patch.object(
        lip, "safe_api_call", side_effect=lambda fn, *_args, **_kwargs: fn()
    ) as safe_call, patch.object(
        lip,
        "LightSourceSnowflake",
        return_value=fake_snowflake_client,
    ), patch.object(
        lip,
        "LightSourceItemGraphQL",
        return_value=MagicMock(
            search_item=MagicMock(return_value=None),
            create_item=MagicMock(),
            update_item=MagicMock(),
        ),
    ), patch.object(
        lip,
        "sync_lightsource_records",
        return_value=SyncDecisionStats(processed=1, inserted=1),
    ) as sync_non_dry:
        lip.lightsource_item_pipeline(
            build_op_context(op_config={"dry_run": False, "batch_size": 1}),
            fake_snowflake,
        )

        non_dry_ops = sync_non_dry.call_args.kwargs["operations"]
        non_dry_ops.search_record("SKU-1")
        non_dry_ops.create_record({"externalId": "SKU-1"})
        non_dry_ops.update_record(
            "SKU-1",
            {"id": "item-id"},
            {"externalId": "SKU-1"},
            {"name": "updated"},
        )
        assert safe_call.call_count >= 3


def test_cbom_pipeline_incremental_filtering_and_options() -> None:
    """Ensure incremental CBOM config and timestamp filters are present."""
    options = _call_private(
        lcp,
        "_parse_cbom_pipeline_options",
        {
            "full_refresh": False,
            "since_ts": "2026-01-01T00:00:00Z",
            "incremental_lookback_minutes": 30,
            "max_parent_parts_per_run": 100000,
            "fetch_workers": 2,
        },
    )
    assert options.full_refresh is False
    assert options.configured_since_ts == "2026-01-01T00:00:00Z"
    assert options.incremental_lookback_minutes == 30
    assert options.max_parent_parts_per_run == 100000
    assert options.fetch_workers == 2

    with patch.object(
        lcp,
        "LightSourceCbomGraphQL",
        return_value=object(),
    ) as gql_cls, patch.object(
        lcp,
        "_fetch_cbom_part_graph",
        side_effect=lambda _client, _settings, part_id: {"id": part_id},
    ):
        fetched = _call_private(
            lcp,
            "_fetch_cbom_part_graphs_for_batch",
            object(),
            options,
            ["part-a", "part-b"],
        )
    assert sorted(graph["id"] for _part_id, graph in fetched) == [
        "part-a",
        "part-b",
    ]
    # `_fetch_cbom_part_graphs_for_batch` builds one client per worker thread
    # (`threading.local()`), so this count is however many threads the pool
    # actually started - not a fixed number. `ThreadPoolExecutor` only reuses
    # a thread that is already idle, so with two parts the second `submit`
    # spawns a second thread unless the first part finished in between. That
    # is a race: it resolves to 1 on a fast, idle machine and to 2 under
    # `pytest -n auto --cov` on a two-core runner, which is what CI is.
    assert 1 <= gql_cls.call_count <= options.fetch_workers

    cutoff = datetime(2026, 1, 1, tzinfo=timezone.utc)
    filtered = _call_private(
        lcp,
        "_filter_cbom_parent_parts",
        [
            {
                "id": "A",
                "latestRevision": {"lastUpdated": "2026-01-03T00:00:00Z"},
            },
            {
                "id": "B",
                "latestRevision": {"lastUpdated": "2025-12-31T00:00:00Z"},
            },
            {"id": "C", "latestRevision": {}},
        ],
        cutoff,
    )
    assert [part["id"] for part in filtered] == ["A", "C"]


def test_cbom_pipeline_asset_dry_run_and_non_dry() -> None:
    """Cover LightSource CBOM extraction in dry-run and write modes."""
    all_parts_options = _call_private(lcp, "_parse_cbom_pipeline_options", {})
    scoped_options = _call_private(
        lcp,
        "_parse_cbom_pipeline_options",
        {"search_queries": [" ROOT-1 ", "ROOT-2", "  "]},
    )
    assert not all_parts_options.search_queries
    assert all_parts_options.show_archived is False
    assert scoped_options.search_queries == ("ROOT-1", "ROOT-2")
    assert _call_private(
        lcp,
        "_has_snowflake_source",
        {
            "revisions": [
                {
                    "customProperties": {
                        "edges": [
                            {
                                "node": {
                                    "metadata": {"name": "Source"},
                                    "stringValue": "snowflake",
                                }
                            }
                        ]
                    }
                }
            ]
        },
    )
    assert not _call_private(
        lcp,
        "_has_snowflake_source",
        {
            "revisions": [
                {
                    "customProperties": {
                        "edges": [
                            {
                                "node": {
                                    "metadata": {"name": "BRAND"},
                                    "stringValue": "SharkNinja",
                                }
                            }
                        ]
                    }
                }
            ]
        },
    )

    dry_run_options = _call_private(
        lcp, "_parse_cbom_pipeline_options", {"dry_run": True}
    )
    with patch.object(lcp, "LightSourceSnowflake") as state_client:
        dry_run_state = _call_private(
            lcp, "_cbom_discovery_state", dry_run_options, object()
        )
    assert dry_run_state.effective_since_ts is None
    assert not dry_run_state.completed_parent_states
    state_client.assert_not_called()

    fake_snowflake = MagicMock()
    fake_conn = MagicMock()
    fake_snowflake.get_connection.return_value.__enter__.return_value = (
        fake_conn
    )

    root_graph = {
        "id": "part-root",
        "externalId": "ROOT-1",
        "archived": False,
        "latestRevision": {"id": "rev-root-2", "lastUpdated": "2026-01-03"},
        "revisions": [
            {
                "id": "rev-root",
                "generation": 1,
                "created": "2026-01-01",
                "lastUpdated": "2026-01-02",
                "num": "ROOT-1",
                "name": "Root",
                "notes": None,
                "quantityPreferredUnit": "COUNT_EACH",
                "quantityType": "COUNT",
                "customProperties": {"edges": []},
                "activeSubcomponents": {
                    "edges": [
                        {
                            "node": {
                                "id": "sub-1",
                                "ord": 1,
                                "quantity": 2,
                                "parentPartRevision": {
                                    "id": "rev-root",
                                    "part": {
                                        "id": "part-root",
                                        "externalId": "ROOT-1",
                                    },
                                },
                                "childPartRevision": {
                                    "id": "rev-child",
                                    "part": {
                                        "id": "part-child",
                                        "externalId": "CHILD-1",
                                    },
                                },
                            }
                        }
                    ]
                },
                "hierarchicalSubcomponentEntries": {
                    "edges": [
                        {
                            "node": {
                                "hierarchyIndex": "1.1",
                                "level": 1,
                                "subcomponent": {
                                    "id": "sub-1",
                                    "quantity": 2,
                                    "parentPartRevision": {
                                        "id": "rev-root",
                                        "part": {
                                            "id": "part-root",
                                            "externalId": "ROOT-1",
                                        },
                                    },
                                    "childPartRevision": {
                                        "id": "rev-child",
                                        "part": {
                                            "id": "part-child",
                                            "externalId": "CHILD-1",
                                        },
                                    },
                                },
                            }
                        }
                    ]
                },
            },
            {
                "id": "rev-root-2",
                "generation": 2,
                "created": "2026-01-03",
                "lastUpdated": "2026-01-03",
                "num": "ROOT-1",
                "name": "Root Updated",
                "notes": "Updated root revision",
                "quantityPreferredUnit": "COUNT_EACH",
                "quantityType": "COUNT",
                "customProperties": {"edges": []},
                "activeSubcomponents": {
                    "edges": [
                        {
                            "node": {
                                "id": "sub-1",
                                "ord": 1,
                                "quantity": 2,
                                "parentPartRevision": {
                                    "id": "rev-root-2",
                                    "part": {
                                        "id": "part-root",
                                        "externalId": "ROOT-1",
                                    },
                                },
                                "childPartRevision": {
                                    "id": "rev-child",
                                    "part": {
                                        "id": "part-child",
                                        "externalId": "CHILD-1",
                                    },
                                },
                            }
                        }
                    ]
                },
                "hierarchicalSubcomponentEntries": {
                    "edges": [
                        {
                            "node": {
                                "hierarchyIndex": "1.1",
                                "level": 1,
                                "subcomponent": {
                                    "id": "sub-1",
                                    "quantity": 2,
                                    "parentPartRevision": {
                                        "id": "rev-root-2",
                                        "part": {
                                            "id": "part-root",
                                            "externalId": "ROOT-1",
                                        },
                                    },
                                    "childPartRevision": {
                                        "id": "rev-child",
                                        "part": {
                                            "id": "part-child",
                                            "externalId": "CHILD-1",
                                        },
                                    },
                                },
                            }
                        }
                    ]
                },
            },
        ],
    }
    child_graph = {
        "id": "part-child",
        "externalId": "CHILD-1",
        "archived": False,
        "latestRevision": {"id": "rev-child", "lastUpdated": "2026-01-01"},
        "revisions": [
            {
                "id": "rev-child",
                "generation": 1,
                "created": "2026-01-01",
                "lastUpdated": "2026-01-01",
                "num": "CHILD-1",
                "name": "Child",
                "notes": None,
                "quantityPreferredUnit": "COUNT_EACH",
                "quantityType": "COUNT",
                "customProperties": {
                    "edges": [
                        {
                            "node": {
                                "id": "prop-1",
                                "visibility": "INTERNAL",
                                "stringValue": "Blue",
                                "numberValue": None,
                                "metadata": {
                                    "id": "meta-1",
                                    "name": "Color",
                                    "valueType": "STRING_VALUE",
                                },
                                "userValue": None,
                            }
                        }
                    ]
                },
                "activeSubcomponents": {"edges": []},
                "hierarchicalSubcomponentEntries": {"edges": []},
            }
        ],
    }

    fake_graphql_client = MagicMock(
        search_bom_parent_parts=MagicMock(
            return_value=[{"id": "part-root", "externalId": "ROOT-1"}]
        ),
        fetch_part_graph=MagicMock(side_effect=[root_graph, child_graph]),
    )

    with patch.object(
        lcp, "LightSourceCbomGraphQL", return_value=fake_graphql_client
    ), patch.object(
        lcp, "safe_api_call", side_effect=lambda fn, *_args, **_kwargs: fn()
    ):
        result = lcp.lightsource_cbom_pipeline(
            build_op_context(op_config={"dry_run": True, "batch_size": 1}),
            fake_snowflake,
        )

    materialize_result = cast(MaterializeResult, result)
    assert materialize_result.metadata is not None
    assert materialize_result.metadata["part_count"] == 2
    assert materialize_result.metadata["revision_diff_count"] == 2
    assert materialize_result.metadata["bom_edge_count"] == 2
    assert materialize_result.metadata["property_count"] == 1
    assert (
        fake_graphql_client.search_bom_parent_parts.call_args.args[0].query
        == ""
    )

    fake_snowflake_client = MagicMock()
    fake_graphql_client_non_dry = MagicMock(
        search_bom_parent_parts=MagicMock(
            return_value=[{"id": "part-root", "externalId": "ROOT-1"}]
        ),
        fetch_part_graph=MagicMock(side_effect=[root_graph, child_graph]),
    )
    with patch.object(
        lcp,
        "LightSourceCbomGraphQL",
        return_value=fake_graphql_client_non_dry,
    ), patch.object(
        lcp, "safe_api_call", side_effect=lambda fn, *_args, **_kwargs: fn()
    ), patch.object(
        lcp,
        "LightSourceSnowflake",
        return_value=fake_snowflake_client,
    ):
        lcp.lightsource_cbom_pipeline(
            build_op_context(op_config={"dry_run": False, "batch_size": 1}),
            fake_snowflake,
        )

    assert fake_snowflake_client.replace_rows_by_key.call_count == 7
    first_write = fake_snowflake_client.replace_rows_by_key.call_args_list[0]
    assert first_write.args[0].columns.tolist() == list(lsc.CBOM_RAW_COLUMNS)
    assert first_write.args[1] == lcp.CBOM_RAW_TABLE
    assert first_write.args[2] == ["part_id"]


def test_cbom_revision_diff_detects_same_count_property_changes() -> None:
    """Ensure revision diffs retain property changes with equal counts."""
    part_graph = {
        "id": "part-1",
        "externalId": "PART-1",
        "revisions": [
            {
                "id": "revision-1",
                "generation": 1,
                "customProperties": {
                    "edges": [
                        {
                            "node": {
                                "metadata": {
                                    "name": "Color",
                                    "valueType": "STRING_VALUE",
                                },
                                "visibility": "INTERNAL",
                                "stringValue": "Blue",
                            }
                        }
                    ]
                },
            },
            {
                "id": "revision-2",
                "generation": 2,
                "customProperties": {
                    "edges": [
                        {
                            "node": {
                                "metadata": {
                                    "name": "Color",
                                    "valueType": "STRING_VALUE",
                                },
                                "visibility": "INTERNAL",
                                "stringValue": "Red",
                            }
                        }
                    ]
                },
            },
        ],
    }

    diff_rows = _call_private(
        lcp,
        "_build_revision_diff_rows",
        part_graph,
        "2026-08-21T00:00:00+00:00",
        "run-1",
    )

    property_diff = next(
        row for row in diff_rows if row["field_name"] == "custom_properties"
    )
    assert "Blue" in property_diff["base_value"]
    assert "Red" in property_diff["compare_value"]


def test_supplier_pipeline_helpers_and_asset_paths() -> None:
    """Cover supplier helper branches and dry/non-dry asset execution."""
    assert (
        _call_private(
            lsp, "_is_excluded_supplier_custom_property", "supplier_id"
        )
        is True
    )
    assert _call_private(lsp, "_founded_year", "Founded in 2012") == "2012"
    assert _call_private(lsp, "_founded_year", "n/a") is None

    assert (
        _call_private(
            lsp, "_normalize_contact_email_identity", "foo@test-example.com"
        )
        == "foo@example.com"
    )
    assert (
        _call_private(lsp, "_is_test_prefixed_email", "foo@test-example.com")
        is True
    )
    assert (
        _call_private(
            lsp,
            "_prefer_contact_email",
            "foo@test-example.com",
            "foo@example.com",
        )
        == "foo@example.com"
    )

    assert _call_private(
        lsp,
        "_build_supplier_contact",
        {"contact_name": "A", "contact_email": "a@example.com"},
        name_columns=("contact_name",),
        email_columns=("contact_email",),
        phone_columns=("contact_phone",),
        title_columns=("contact_title",),
    ) == {"display_name": "A", "email": "a@example.com"}

    contacts = _call_private(
        lsp,
        "_supplier_contacts",
        {
            "contact_name": "Alice",
            "contact_email": "alice@test-example.com",
            "contact_mobile_phone": "123",
            "business_manager_name": "Alice",
            "business_manager_email": "alice@example.com",
            "business_manager_phone": "123",
        },
    )
    assert len(contacts) == 1
    assert contacts[0]["email"] == "alice@example.com"

    fake_snowflake = MagicMock()
    fake_conn = MagicMock()
    fake_snowflake.get_connection.return_value.__enter__.return_value = (
        fake_conn
    )

    fake_snowflake_client = MagicMock()
    fake_snowflake_client.fetch_data.return_value = object()
    fake_snowflake_client.convert_to_dict.return_value = [
        {"supplier_id": "SUP-1", "supplier_name": "Supplier A"}
    ]

    with patch.object(
        lsp, "LightSourceSnowflake", return_value=fake_snowflake_client
    ), patch.object(
        lsp,
        "LightSourceSupplierGraphQL",
        return_value=MagicMock(),
    ) as gql_cls, patch.object(
        lsp,
        "sync_lightsource_records",
        return_value=SyncDecisionStats(processed=1, inserted=1),
    ) as sync_records:
        result = lsp.lightsource_supplier_pipeline(
            build_op_context(op_config={"dry_run": True, "batch_size": 1}),
            fake_snowflake,
        )

    materialize_result = cast(MaterializeResult, result)
    assert materialize_result.metadata is not None
    assert materialize_result.metadata["records_processed"] == 1
    dry_ops = sync_records.call_args.kwargs["operations"]
    assert dry_ops.create_record({"external_id": "SUP-1"}) is None
    assert gql_cls.call_count == 1

    with patch.object(
        lsp, "safe_api_call", side_effect=lambda fn, *_args, **_kwargs: fn()
    ) as safe_call, patch.object(
        lsp,
        "LightSourceSnowflake",
        return_value=fake_snowflake_client,
    ), patch.object(
        lsp,
        "LightSourceSupplierGraphQL",
        return_value=MagicMock(
            search_supplier=MagicMock(return_value=None),
            create_supplier=MagicMock(),
            update_supplier=MagicMock(),
        ),
    ), patch.object(
        lsp,
        "sync_lightsource_records",
        return_value=SyncDecisionStats(processed=1, inserted=1),
    ) as sync_non_dry:
        lsp.lightsource_supplier_pipeline(
            build_op_context(op_config={"dry_run": False, "batch_size": 1}),
            fake_snowflake,
        )

        non_dry_ops = sync_non_dry.call_args.kwargs["operations"]
        non_dry_ops.search_record("SUP-1")
        non_dry_ops.create_record(
            {"external_id": "SUP-1", "display_name": "S"}
        )
        non_dry_ops.update_record(
            "SUP-1",
            {"id": "sup-id"},
            {"external_id": "SUP-1", "display_name": "S"},
            {"custom_properties": []},
        )
        assert safe_call.call_count >= 3


def test_supplier_pipeline_aggregates_duplicate_supplier_rows_before_sync() -> (
    None
):
    """Ensure duplicate Snowflake rows merge into a single supplier payload."""
    fake_snowflake = MagicMock()
    fake_conn = MagicMock()
    fake_snowflake.get_connection.return_value.__enter__.return_value = (
        fake_conn
    )

    fake_snowflake_client = MagicMock()
    fake_snowflake_client.fetch_data.return_value = object()
    fake_snowflake_client.convert_to_dict.return_value = [
        {
            "supplier_id": "SUP-AGG-1",
            "supplier_name": "Factory Agg",
            "product_name": "Widget B",
            "subcontractor_name": "Sub B",
            "contact_name": "Alice",
            "contact_email": "alice@example.com",
        },
        {
            "supplier_id": "SUP-AGG-1",
            "supplier_name": "Factory Agg",
            "product_name": "Widget A",
            "subcontractor_name": "Sub A",
            "contact_name": "Bob",
            "contact_email": "bob@example.com",
        },
    ]

    with patch.object(
        lsp, "LightSourceSnowflake", return_value=fake_snowflake_client
    ), patch.object(
        lsp,
        "LightSourceSupplierGraphQL",
        return_value=MagicMock(),
    ), patch.object(
        lsp,
        "sync_lightsource_records",
        return_value=SyncDecisionStats(processed=1, inserted=1),
    ) as sync_records:
        lsp.lightsource_supplier_pipeline(
            build_op_context(op_config={"dry_run": True, "batch_size": 10}),
            fake_snowflake,
        )

    records = sync_records.call_args.kwargs["records"]
    assert len(records) == 1
    supplier_payload = records[0]
    custom_properties = {
        prop["label"]: prop["value"]
        for prop in supplier_payload["custom_properties"]
    }
    assert custom_properties["Product Name"] == "Widget A | Widget B"
    assert custom_properties["Subcontractor Name"] == "Sub A | Sub B"
    contact_emails = {
        str(contact.get("email") or "")
        for contact in supplier_payload["contacts"]
    }
    assert contact_emails == {"alice@example.com", "bob@example.com"}
