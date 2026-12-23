"""Reusable LightSource GraphQL operations for supplier synchronization."""

from __future__ import annotations

import os
from typing import Any, Optional

from sharkninja.apac_supply_chain.light_source_constant import (
    COMMON_LIGHTSOURCE_API_KEY_ENV,
    SUPPLIER_BY_EXTERNAL_ID_QUERY,
    SUPPLIER_CREATE_CONTACT_MUTATION,
    SUPPLIER_CREATE_MUTATION,
    SUPPLIER_SET_PROPERTY_MUTATION,
    SUPPLIER_UPDATE_CONTACT_MUTATION,
    SUPPLIER_UPDATE_MUTATION,
)
from sharkninja.apac_supply_chain.resources.lightsource_item_graphql import (
    _graphql_client_options,
)
from sharkninja.apac_supply_chain.resources.lightsource_util import (
    LightSourceGraphQLClient,
)


class LightSourceSupplierGraphQL:
    """GraphQL client wrapper for LightSource supplier operations."""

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

    def fetch_suppliers(
        self,
        variables: dict[str, Any],
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Fetches supplier search data from LightSource."""
        return self.execute_query(SUPPLIER_BY_EXTERNAL_ID_QUERY, variables)

    def parse_supplier_response(
        self, response: dict[str, Any]
    ) -> dict[str, Any]:
        """Extracts the supplier lookup payload from a GraphQL response."""
        return response.get("clientUserInfo", {})

    def fetch_supplier_by_external_id(
        self,
        external_id: str,
    ) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        """Fetches a single supplier node by external ID."""
        response, request_id = self.fetch_suppliers(
            {"externalId": external_id}
        )
        supplier = (
            self.parse_supplier_response(response)
            .get("team", {})
            .get("rolodexCompanyByExternalId")
        )
        return supplier, request_id

    def search_supplier(self, supplier_key: str) -> Optional[dict[str, Any]]:
        """Returns a supplier by its external identifier when present."""
        supplier, _ = self.fetch_supplier_by_external_id(supplier_key)
        return supplier

    def update_supplier(
        self,
        company_id: str,
        display_name: str | dict[str, Any],
        external_id: Optional[str] = None,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Updates a LightSource supplier company."""
        supplier_payload = self._coerce_supplier_payload(
            display_name, external_id
        )
        response, request_id = self.execute_query(
            SUPPLIER_UPDATE_MUTATION,
            {
                "input": {
                    "companyId": company_id,
                    "displayName": supplier_payload["display_name"],
                    "externalId": supplier_payload["external_id"],
                }
            },
        )
        self._sync_supplier_details(
            company_id,
            supplier_payload,
            supplier_payload.get("__existing_supplier"),
        )
        return response, request_id

    def create_supplier(
        self,
        display_name: str | dict[str, Any],
        external_id: Optional[str] = None,
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Creates a LightSource supplier company."""
        supplier_payload = self._coerce_supplier_payload(
            display_name, external_id
        )
        response, request_id = self.execute_query(
            SUPPLIER_CREATE_MUTATION,
            {
                "input": {
                    "displayName": supplier_payload["display_name"],
                    "externalId": supplier_payload["external_id"],
                }
            },
        )
        company_id = (
            response.get("rolodexCreateCompany", {})
            .get("newCompany", {})
            .get("node", {})
            .get("id")
        )
        if company_id:
            self._sync_supplier_details(
                str(company_id),
                supplier_payload,
                supplier_payload.get("__existing_supplier"),
            )
        return response, request_id

    def set_supplier_property(
        self,
        input_payload: dict[str, Any],
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Sets a LightSource supplier property or known property."""
        return self.execute_query(
            SUPPLIER_SET_PROPERTY_MUTATION, {"input": input_payload}
        )

    def create_supplier_contact(
        self,
        input_payload: dict[str, Any],
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Creates a LightSource supplier contact."""
        return self.execute_query(
            SUPPLIER_CREATE_CONTACT_MUTATION, {"input": input_payload}
        )

    def update_supplier_contact(
        self,
        input_payload: dict[str, Any],
    ) -> tuple[dict[str, Any], Optional[str]]:
        """Updates a LightSource supplier contact."""
        return self.execute_query(
            SUPPLIER_UPDATE_CONTACT_MUTATION, {"input": input_payload}
        )

    def _coerce_supplier_payload(
        self,
        display_name: str | dict[str, Any],
        external_id: Optional[str],
    ) -> dict[str, Any]:
        """Internal helper for coerce supplier payload."""
        if isinstance(display_name, dict):
            payload = dict(display_name)
        else:
            payload = {
                "display_name": display_name,
                "external_id": external_id,
            }
        if not payload.get("display_name") or not payload.get("external_id"):
            raise ValueError(
                "Supplier payload requires display_name and external_id"
            )
        return payload

    def _sync_supplier_details(
        self,
        company_id: str,
        supplier_payload: dict[str, Any],
        existing_supplier: Optional[dict[str, Any]],
    ) -> None:
        """Internal helper for sync supplier details."""
        for prop in supplier_payload.get("known_properties", []):
            self._set_supplier_property_if_needed(
                company_id, prop, existing_supplier
            )
        for prop in supplier_payload.get("custom_properties", []):
            self._set_supplier_property_if_needed(
                company_id, prop, existing_supplier
            )
        for contact in supplier_payload.get("contacts", []):
            self._upsert_supplier_contact(
                company_id, contact, existing_supplier
            )

    def _set_supplier_property_if_needed(
        self,
        company_id: str,
        prop: dict[str, Any],
        existing_supplier: Optional[dict[str, Any]],
    ) -> None:
        """Internal helper for set supplier property if needed."""
        existing_known = {
            str(entry.get("knownPropertyVariant") or "").upper(): str(
                entry.get("value") or ""
            )
            for entry in (existing_supplier or {}).get("knownProperties", [])
        }
        existing_custom = {
            str(edge.get("node", {}).get("label") or "")
            .strip()
            .lower(): str(edge.get("node", {}).get("value") or "")
            for edge in (existing_supplier or {})
            .get("properties", {})
            .get("edges", [])
        }

        input_payload = {
            "companyId": company_id,
            "value": prop["value"],
        }
        if prop.get("known_property_variant"):
            variant = str(prop["known_property_variant"]).upper()
            if existing_known.get(variant) == str(prop["value"]):
                return
            input_payload["knownPropertyVariant"] = variant
        else:
            label = str(prop["label"])
            if existing_custom.get(label.lower()) == str(prop["value"]):
                return
            input_payload["label"] = label

        self.set_supplier_property(input_payload)

    def _upsert_supplier_contact(
        self,
        company_id: str,
        contact: dict[str, Any],
        existing_supplier: Optional[dict[str, Any]],
    ) -> None:
        """Internal helper for upsert supplier contact."""
        existing_contact = self._find_existing_contact(
            contact, existing_supplier
        )
        if existing_contact:
            input_payload: dict[str, Any] = {
                "contactId": existing_contact["id"]
            }
            field_map = {
                "display_name": "displayName",
                "email": "email",
                "phone": "phoneNumber",
                "title": "title",
            }
            for source_key, target_key in field_map.items():
                value = str(contact.get(source_key) or "").strip()
                existing_value = str(
                    existing_contact.get(source_key) or ""
                ).strip()
                if value and value != existing_value:
                    input_payload[target_key] = {
                        "updateType": "SET",
                        "newValue": value,
                    }
            if len(input_payload) > 1:
                self.update_supplier_contact(input_payload)
            return

        email = str(contact.get("email") or "").strip()
        if not email:
            return
        input_payload = {
            "rolodexCompanyId": company_id,
            "displayName": str(contact.get("display_name") or email),
            "email": email,
        }
        phone = str(contact.get("phone") or "").strip()
        title = str(contact.get("title") or "").strip()
        if phone:
            input_payload["phone"] = phone
        if title:
            input_payload["title"] = title
        self.create_supplier_contact(input_payload)

    def _find_existing_contact(
        self,
        contact: dict[str, Any],
        existing_supplier: Optional[dict[str, Any]],
    ) -> Optional[dict[str, str]]:
        """Internal helper for find existing contact."""
        email = str(contact.get("email") or "").strip().lower()
        display_name = str(contact.get("display_name") or "").strip().lower()
        phone = str(contact.get("phone") or "").strip().lower()
        for edge in (
            (existing_supplier or {})
            .get("searchContacts", {})
            .get("edges", [])
        ):
            node = edge.get("node", {})
            existing_email = str(node.get("email") or "").strip().lower()
            existing_name = str(node.get("displayName") or "").strip().lower()
            existing_phone = str(node.get("phone") or "").strip().lower()
            if email and existing_email == email:
                return {
                    "id": str(node.get("id")),
                    "display_name": str(node.get("displayName") or ""),
                    "email": str(node.get("email") or ""),
                    "phone": str(node.get("phone") or ""),
                    "title": str(node.get("title") or ""),
                }
            if (
                display_name
                and existing_name == display_name
                and (not phone or existing_phone == phone)
            ):
                return {
                    "id": str(node.get("id")),
                    "display_name": str(node.get("displayName") or ""),
                    "email": str(node.get("email") or ""),
                    "phone": str(node.get("phone") or ""),
                    "title": str(node.get("title") or ""),
                }
        return None
