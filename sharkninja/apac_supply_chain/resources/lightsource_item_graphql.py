"""Reusable LightSource GraphQL operations for item synchronization."""

from __future__ import annotations

import os
import time
from typing import Any, Optional

from sharkninja.apac_supply_chain.light_source_constant import (
    COMMON_BACKOFF_SECONDS,
    COMMON_COMMIT_MAX_ATTEMPTS,
    COMMON_COMMIT_RETRY_SECONDS,
    COMMON_LIGHTSOURCE_API_KEY_ENV,
    COMMON_LIGHTSOURCE_CONTENT_TYPE,
    COMMON_LIGHTSOURCE_ORIGIN,
    COMMON_MAX_RETRIES,
    COMMON_SUCCESS_COMMIT_STATES,
    COMMON_TIMEOUT_SECONDS,
    ITEM_PART_SEARCH_BY_EXTERNAL_ID_QUERY,
    ITEM_SYNC_COMMIT_MUTATION,
    ITEM_SYNC_START_MUTATION,
    ITEM_SYNC_TRANSACTION_STATUS_QUERY,
    ITEM_SYNC_UPLOAD_MUTATION,
    ITEM_UPDATE_PARTS_MUTATION,
)
from sharkninja.apac_supply_chain.resources.lightsource_util import (
    GraphQLRequestError,
    LightSourceGraphQLClient,
)


def _graphql_client_options(
    headers: Optional[dict[str, str]],
    client_options: dict[str, Any],
) -> dict[str, Any]:
    """Internal helper for graphql client options."""
    merged_headers = dict(headers or {})
    merged_headers.setdefault("Content-Type", COMMON_LIGHTSOURCE_CONTENT_TYPE)
    merged_headers.setdefault("Origin", COMMON_LIGHTSOURCE_ORIGIN)
    options: dict[str, Any] = {
        "headers": merged_headers,
        "timeout_seconds": client_options.pop(
            "timeout_seconds", COMMON_TIMEOUT_SECONDS
        ),
        "max_retries": client_options.pop("max_retries", COMMON_MAX_RETRIES),
        "backoff_seconds": client_options.pop(
            "backoff_seconds", COMMON_BACKOFF_SECONDS
        ),
    }
    session = client_options.pop("session", None)
    if session is not None:
        options["session"] = session
    options.update(client_options)
    return options


class LightSourceItemGraphQL:
    """GraphQL client wrapper for LightSource item operations."""

    def __init__(
        self,
        api_url: Optional[str] = None,
        headers: Optional[dict[str, str]] = None,
        **client_options: Any,
    ) -> None:
        """Initialize the instance with required dependencies."""
        endpoint = api_url or os.getenv("LS_GRAPHQL_DOMAIN") or ""
        self.client = LightSourceGraphQLClient(
            endpoint=endpoint,
            api_key=os.getenv(COMMON_LIGHTSOURCE_API_KEY_ENV),
            **_graphql_client_options(headers, dict(client_options)),
        )

    def execute_query(
        self,
        query: str,
        variables: Optional[dict[str, Any]] = None,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Executes a GraphQL request and returns response data and request ID."""
        return self.client.execute(query, variables)

    def execute(
        self,
        query: str,
        variables: Optional[dict[str, Any]] = None,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Compatibility wrapper for existing call sites."""
        return self.execute_query(query, variables)

    def fetch_items(
        self,
        variables: dict[str, Any],
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Fetches item search data from LightSource."""
        return self.execute_query(
            ITEM_PART_SEARCH_BY_EXTERNAL_ID_QUERY, variables
        )

    def parse_item_response(self, response: dict[str, Any]) -> dict[str, Any]:
        """Extracts the item search payload from a GraphQL response."""
        return response.get("partSearch", {})

    def fetch_part_by_external_id(
        self,
        external_id: str,
    ) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        """Fetches a single part node by external ID."""
        response, request_id = self.fetch_items({"query": external_id})
        edges = self.parse_item_response(response).get("edges", [])
        for edge in edges:
            node = edge.get("node", {})
            if (
                str(node.get("externalId") or "").strip().lower()
                == external_id.strip().lower()
            ):
                return node, request_id
        return None, request_id

    def search_item(self, item_key: str) -> Optional[dict[str, Any]]:
        """Returns an item by its external identifier when present."""
        item, _ = self.fetch_part_by_external_id(item_key)
        return item

    def create_item(
        self,
        payload: dict[str, Any],
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Creates a LightSource item through a one-item sync batch."""
        return self._submit_item_sync_batch(
            [self._clean_item_payload(payload)],
            transaction_name="APAC Dagster Item Create",
        )

    def update_item(
        self,
        item_id: str,
        payload: dict[str, Any],
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Updates a LightSource item through a one-item sync batch."""
        _ = item_id
        existing_item = payload.get("__existing_item")
        merged_payload = self._merge_item_payload(existing_item, payload)
        return self._submit_item_sync_batch(
            [merged_payload],
            transaction_name="APAC Dagster Item Delta Update",
        )

    def begin_item_sync_transaction(self) -> tuple[str, Optional[str]]:
        """Begins a LightSource item sync transaction."""
        response, request_id = self.execute_query(
            ITEM_SYNC_START_MUTATION,
            {"input": {"transactionName": "APAC Dagster Item Sync"}},
        )
        sync_id = (
            response.get("itemSyncBeginTransaction", {})
            .get("itemSyncTransaction", {})
            .get("id")
        )
        if not sync_id:
            raise GraphQLRequestError("Failed to start item sync transaction")
        return str(sync_id), request_id

    def upload_item_sync_batch(
        self,
        sync_id: str,
        chunk: list[dict[str, Any]],
        is_last_batch: bool,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Uploads a LightSource item sync batch."""
        return self.execute_query(
            ITEM_SYNC_UPLOAD_MUTATION,
            {
                "input": {
                    "syncId": sync_id,
                    "isLastBatch": is_last_batch,
                    "partSyncBatchRequest": {"parts": chunk},
                }
            },
        )

    def commit_item_sync_transaction(
        self,
        sync_id: str,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Commits a LightSource item sync transaction."""
        return self.execute_query(
            ITEM_SYNC_COMMIT_MUTATION,
            {
                "input": {
                    "transactionId": sync_id,
                    "allowMissingFiles": True,
                    "ignoreInvalidPropertyValue": True,
                    "unknownProgramPolicy": "CREATE",
                }
            },
        )

    def update_parts(
        self,
        update_options: list[dict[str, Any]],
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Submits targeted part updates."""
        return self.execute_query(
            ITEM_UPDATE_PARTS_MUTATION,
            {"input": {"options": update_options}},
        )

    def get_item_sync_transaction_status(
        self,
        sync_id: str,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Fetches the latest commit state for an item sync transaction."""
        return self.execute_query(
            ITEM_SYNC_TRANSACTION_STATUS_QUERY,
            {"id": sync_id},
        )

    def _submit_item_sync_batch(
        self,
        items: list[dict[str, Any]],
        *,
        transaction_name: str,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Internal helper for submit item sync batch."""
        sanitized_items = [
            self._sanitize_item_sync_part_input(item) for item in items
        ]
        response, request_id = self.execute_query(
            ITEM_SYNC_START_MUTATION,
            {"input": {"transactionName": transaction_name}},
        )
        sync_id = (
            response.get("itemSyncBeginTransaction", {})
            .get("itemSyncTransaction", {})
            .get("id")
        )
        if not sync_id:
            raise GraphQLRequestError("Failed to start item sync transaction")

        _, request_id = self.execute_query(
            ITEM_SYNC_UPLOAD_MUTATION,
            {
                "input": {
                    "syncId": sync_id,
                    "isLastBatch": True,
                    "partSyncBatchRequest": {"parts": sanitized_items},
                }
            },
        )
        commit_response, commit_request_id = self.commit_item_sync_transaction(
            str(sync_id)
        )
        self._validate_item_sync_commit(commit_response, str(sync_id))
        return commit_response, commit_request_id or request_id

    def _sanitize_item_sync_part_input(
        self,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Internal helper for sanitize item sync part input."""
        clean_payload = self._clean_item_payload(payload)
        sanitized = self._filter_allowed_item_sync_fields(clean_payload)

        external_id = str(sanitized.get("externalId") or "").strip()
        if not external_id:
            raise ValueError("Item sync payload missing externalId")
        sanitized["externalId"] = external_id
        sanitized["fileExternalIds"] = self._normalize_non_empty_string_list(
            sanitized.get("fileExternalIds")
        )
        sanitized["programs"] = self._normalize_non_empty_string_list(
            sanitized.get("programs")
        )
        sanitized["properties"] = self._sanitize_sync_properties(
            sanitized.get("properties")
        )
        sanitized["subcomponents"] = self._sanitize_sync_subcomponents(
            sanitized.get("subcomponents")
        )
        self._normalize_optional_text_fields(
            sanitized,
            ("category", "name", "notes", "num", "targetCost"),
        )

        return sanitized

    def _filter_allowed_item_sync_fields(
        self,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Internal helper for filter allowed item sync fields."""
        allowed_fields = {
            "category",
            "defaultUnit",
            "externalId",
            "fileExternalIds",
            "measure",
            "name",
            "notes",
            "num",
            "programs",
            "properties",
            "subcomponents",
            "targetCost",
        }
        return {
            field: payload[field]
            for field in allowed_fields
            if field in payload
        }

    def _normalize_non_empty_string_list(
        self,
        value: Any,
    ) -> list[str]:
        """Internal helper for normalize non empty string list."""
        list_value = value if isinstance(value, list) else []
        return [
            str(entry).strip() for entry in list_value if str(entry).strip()
        ]

    def _sanitize_sync_properties(
        self,
        value: Any,
    ) -> list[dict[str, Any]]:
        """Internal helper for sanitize sync properties."""
        properties = value if isinstance(value, list) else []
        sanitized_properties: list[dict[str, Any]] = []
        for property_value in properties:
            if not isinstance(property_value, dict):
                continue
            property_input: dict[str, Any] = property_value
            name = str(property_input.get("name") or "").strip()
            property_value_text = str(
                property_input.get("value") or ""
            ).strip()
            if not name or not property_value_text:
                continue
            property_entry: dict[str, Any] = {
                "name": name,
                "value": property_value_text,
            }
            if property_input.get("valueType") is not None:
                property_entry["valueType"] = property_input["valueType"]
            if property_input.get("visibleToSuppliers") is not None:
                property_entry["visibleToSuppliers"] = bool(
                    property_input["visibleToSuppliers"]
                )
            sanitized_properties.append(property_entry)
        return sanitized_properties

    def _sanitize_sync_subcomponents(
        self,
        value: Any,
    ) -> list[dict[str, str]]:
        """Internal helper for sanitize sync subcomponents."""
        subcomponents = value if isinstance(value, list) else []
        sanitized_subcomponents: list[dict[str, str]] = []
        for subcomponent_value in subcomponents:
            if not isinstance(subcomponent_value, dict):
                continue
            subcomponent_input: dict[str, Any] = subcomponent_value
            subcomponent_external_id = str(
                subcomponent_input.get("subcomponentExternalId") or ""
            ).strip()
            if not subcomponent_external_id:
                continue
            subcomponent_entry = {
                "subcomponentExternalId": subcomponent_external_id
            }
            if subcomponent_input.get("quantity") is not None:
                quantity = str(
                    subcomponent_input.get("quantity") or ""
                ).strip()
                if quantity:
                    subcomponent_entry["quantity"] = quantity
            sanitized_subcomponents.append(subcomponent_entry)
        return sanitized_subcomponents

    def _normalize_optional_text_fields(
        self,
        payload: dict[str, Any],
        fields: tuple[str, ...],
    ) -> None:
        """Internal helper for normalize optional text fields."""
        for field in fields:
            if payload.get(field) is None:
                continue
            normalized = str(payload[field]).strip()
            if normalized:
                payload[field] = normalized
            else:
                payload.pop(field, None)

    def _validate_item_sync_commit(
        self,
        commit_response: dict[str, Any],
        sync_id: str,
    ) -> None:
        """Internal helper for validate item sync commit."""
        commit_data = commit_response.get("itemSyncCommitTransaction", {})
        result = commit_data.get("result", {})
        result_type = str(result.get("__typename") or "")

        # Backward-compatible success path for commit responses that only
        # return transactionId without union result details.
        if (
            not result_type
            and str(commit_data.get("transactionId") or "").strip()
        ):
            return

        if result_type == "FinishedItemSyncTransaction":
            state = (
                result.get("commit", {}).get("state")
                or result.get("latestCommit", {}).get("state")
                or ""
            )
            if state and state in COMMON_SUCCESS_COMMIT_STATES:
                return
            raise GraphQLRequestError(
                f"Item sync commit finished with non-success state: {state}"
            )

        if result_type == "InProgressItemSyncTransaction":
            state = self._wait_for_item_sync_commit_state(sync_id)
            if state in COMMON_SUCCESS_COMMIT_STATES:
                return
            raise GraphQLRequestError(
                f"Item sync commit did not complete successfully: {state}"
            )

        if result_type == "ItemSyncValidationReport":
            details_value: Any = result.get("details", [])
            details: list[Any] = (
                details_value if isinstance(details_value, list) else []
            )
            violations: list[str] = []
            for detail_value in details:
                if not isinstance(detail_value, dict):
                    continue
                detail: dict[str, Any] = detail_value
                detail_type = str(detail.get("__typename") or "UNKNOWN")
                detail_copy: dict[str, Any] = {
                    key: value
                    for key, value in detail.items()
                    if key != "__typename"
                }
                violations.append(f"{detail_type}: {detail_copy}")
            details_message = (
                "; ".join(violations) or "Unknown validation error"
            )
            raise GraphQLRequestError(
                f"Item sync validation failed: {details_message}"
            )

        raise GraphQLRequestError(
            "Unexpected item sync commit result type: "
            f"{result_type or '<missing>'}"
        )

    def _wait_for_item_sync_commit_state(self, sync_id: str) -> str:
        """Internal helper for wait for item sync commit state."""
        latest_state = "UNKNOWN"
        for _ in range(COMMON_COMMIT_MAX_ATTEMPTS):
            status_response, _ = self.get_item_sync_transaction_status(sync_id)
            latest_state = (
                status_response.get("itemSyncTransaction", {})
                .get("latestCommit", {})
                .get("state")
                or latest_state
            )
            if latest_state in COMMON_SUCCESS_COMMIT_STATES:
                return latest_state
            if latest_state in {"ERROR", "CANCELLED"}:
                return latest_state
            time.sleep(COMMON_COMMIT_RETRY_SECONDS)
        return latest_state

    def _merge_item_payload(
        self,
        existing_item: Optional[dict[str, Any]],
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Internal helper for merge item payload."""
        clean_payload = self._clean_item_payload(payload)
        if not existing_item:
            return clean_payload

        revision = existing_item.get("latestRevision", {})
        merged_payload: dict[str, Any] = {
            "externalId": existing_item.get("externalId"),
            "name": revision.get("name"),
            "num": revision.get("num"),
            "notes": revision.get("notes"),
            "measure": revision.get("quantityType") or "COUNT",
            "defaultUnit": revision.get("quantityPreferredUnit")
            or "COUNT_EACH",
            "category": existing_item.get("category", {}).get("name"),
            "programs": [
                edge.get("node", {}).get("name")
                for edge in existing_item.get("programs", {}).get("edges", [])
                if edge.get("node", {}).get("name")
            ],
            "properties": self._extract_properties(existing_item),
            "subcomponents": self._extract_subcomponents(existing_item),
            "fileExternalIds": [],
        }
        merged_payload.update(clean_payload)
        return merged_payload

    def _clean_item_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Internal helper for clean item payload."""
        return {
            key: value
            for key, value in payload.items()
            if not key.startswith("__") and value is not None
        }

    def _extract_properties(
        self, item: dict[str, Any]
    ) -> list[dict[str, str]]:
        """Internal helper for extract properties."""
        properties: list[dict[str, str]] = []
        edges = (
            item.get("latestRevision", {})
            .get("customProperties", {})
            .get("edges", [])
        )
        for edge in edges:
            node = edge.get("node", {})
            metadata = node.get("propertyMetadata", {})
            name = metadata.get("name")
            value = node.get("stringValue")
            if value is None and node.get("numberValue") is not None:
                value = str(node.get("numberValue"))
            if name and value is not None:
                properties.append({"name": str(name), "value": str(value)})
        return properties

    def _extract_subcomponents(
        self, item: dict[str, Any]
    ) -> list[dict[str, str]]:
        """Internal helper for extract subcomponents."""
        subcomponents: list[dict[str, str]] = []
        edges = (
            item.get("latestRevision", {})
            .get("activeSubcomponents", {})
            .get("edges", [])
        )
        for edge in edges:
            node = edge.get("node", {})
            child_external_id = (
                node.get("childPartRevision", {})
                .get("part", {})
                .get("externalId")
            )
            if not child_external_id:
                continue
            entry = {"subcomponentExternalId": str(child_external_id)}
            if node.get("quantity") is not None:
                entry["quantity"] = str(node.get("quantity"))
            subcomponents.append(entry)
        return subcomponents
