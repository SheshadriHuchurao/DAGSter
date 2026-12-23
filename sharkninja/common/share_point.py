"""This module is for interacting with SharePoint."""

import office365
import pydantic
from office365 import graph_client

import dagster


class Resource(dagster.ConfigurableResource):
    """A SharePoint resource."""

    tenant_id: str
    client_id: str
    client_secret: str
    _client: graph_client.GraphClient = pydantic.PrivateAttr()

    def setup_for_execution(
        self, context: dagster.InitResourceContext
    ) -> None:
        """Creates a SharePoint client."""
        assert context.log
        context.log.info("Creating a SharePoint client")
        self._client = graph_client.GraphClient(tenant=self.tenant_id)
        self._client.with_client_secret(
            client_id=self.client_id,
            client_secret=self.client_secret,
        )
        context.log.info("SharePoint client created")

    def get_general_folder(
        self,
        site_name: str,
    ) -> office365.onedrive.driveitems.driveItem.DriveItem:
        """Returns a handle on the folder "General" for a site."""
        site = (
            self._client.sites.get_by_url(
                f"europro365.sharepoint.com:/sites/{site_name}"
            )
            .get()
            .execute_query()
        )
        folders = (
            site.lists["Documents"].drive.root.get_folders().execute_query()
        )
        return get_item(folders, "General")

    def get_general_folder_contents(
        self,
        site_name: str,
    ) -> office365.entity_collection.EntityCollection:
        """Returns the contents of the folder "General" for a site."""
        general_folder = self.get_general_folder(site_name)
        return general_folder.get_folders().execute_query()

    def get_folder(
        self,
        site_name: str,
        folder_path: str,
    ) -> office365.onedrive.driveitems.driveItem.DriveItem:
        """A folder within a site's Documents library, located by path.

        Args:
            site_name: The SharePoint site name (e.g. "ITIntranet/GlobalDataExports").
            folder_path: Slash-separated path from the library root
                (e.g. "Sales/ConsensusSnapshot/test").
        """
        site = (
            self._client.sites.get_by_url(
                f"europro365.sharepoint.com:/sites/{site_name}"
            )
            .get()
            .execute_query()
        )
        current = site.lists["Documents"].drive.root
        for part in folder_path.split("/"):
            if not part:
                continue
            children = current.get_folders().execute_query()
            try:
                current = get_item(children, part)
            except ValueError:
                current = current.create_folder(part).execute_query()
        return current


def get_item(
    collection: office365.entity_collection.EntityCollection, name: str
) -> office365.onedrive.driveitems.driveItem.DriveItem:
    """Returns an item from a SharePoint collection."""
    for item in collection:
        if item.name == name:
            return item
    raise ValueError(f'Item with name "{name}" not found.')
