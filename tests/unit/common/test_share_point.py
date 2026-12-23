"""Unit tests for the SharePoint resource."""

from unittest import mock

import pytest

import dagster
from sharkninja.common import share_point

# It is fine for tests to access protected members.
# pylint: disable=protected-access


def test_share_point_resource() -> None:
    """Tests the SharePoint resource class."""
    resource = share_point.Resource(
        tenant_id="tenant", client_id="client", client_secret="secret"
    )
    with mock.patch(
        "sharkninja.common.share_point.graph_client.GraphClient"
    ) as graph_client_cls:
        client_instance = graph_client_cls.return_value
        context = dagster.build_init_resource_context()
        resource.setup_for_execution(context)

    graph_client_cls.assert_called_once_with(tenant="tenant")
    client_instance.with_client_secret.assert_called_once_with(
        client_id="client", client_secret="secret"
    )
    assert resource._client is client_instance


def test_get_general_folder_contents() -> None:
    """Tests retrieving the contents of the General folder."""
    resource = share_point.Resource(
        tenant_id="tenant", client_id="client", client_secret="secret"
    )
    share_point_client = mock.Mock()
    resource._client = share_point_client
    share_point_client.sites = mock.Mock()
    to_execute = (
        share_point_client.sites.get_by_url.return_value.get.return_value
    )
    site = to_execute.execute_query.return_value
    documents_list = mock.Mock()
    site.lists = {"Documents": documents_list}
    folders_query = (
        documents_list.drive.root.get_folders.return_value.execute_query
    )
    general_folder = mock.Mock()
    general_folder.name = "General"
    general_folder.get_folders.return_value.execute_query.return_value = {
        "content": "value"
    }
    other_folder = mock.Mock()
    other_folder.name = "Other"
    folders_query.return_value = [other_folder, general_folder]

    result = resource.get_general_folder_contents("some_site")

    share_point_client.sites.get_by_url.assert_called_once_with(
        "europro365.sharepoint.com:/sites/some_site"
    )
    assert result == {"content": "value"}


def test_get_item_not_found() -> None:
    """Tests raising an error when an item is missing."""
    item = mock.Mock()
    item.name = "Other"

    with pytest.raises(
        ValueError, match='Item with name "Missing" not found.'
    ):
        share_point.get_item([item], "Missing")


def test_get_item_found() -> None:
    """Tests retrieving an item by name."""
    matching_item = mock.Mock()
    matching_item.name = "Matching"
    other_item = mock.Mock()
    other_item.name = "Other"

    result = share_point.get_item([other_item, matching_item], "Matching")

    assert result is matching_item
