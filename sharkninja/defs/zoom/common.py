import importlib
from base64 import b64encode
from typing import Any, Callable, Dict

from dlt.common.configuration import configspec
from dlt.sources.helpers.rest_client.auth import OAuth2ClientCredentials


# pylint: disable=abstract-method
@configspec
class OAuth2ClientCredentialsHTTPBasic(OAuth2ClientCredentials):
    """Used e.g. by Zoom Video Communications, Inc."""

    def build_access_token_request(self) -> Dict[str, Any]:
        authentication: str = b64encode(
            f"{self.client_id}:{self.client_secret}".encode()
        ).decode()
        return {
            "headers": {
                "Authorization": f"Basic {authentication}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            "data": self.access_token_request_data,
        }


# pylint: enable=abstract-method


def get_dlt_method(path: str) -> Callable:
    module_name, object_name = path.rsplit(".", 1)
    module = importlib.import_module(module_name, "sharkninja.defs.zoom")
    return getattr(module, object_name)
