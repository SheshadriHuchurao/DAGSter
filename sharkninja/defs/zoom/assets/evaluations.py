"""In this module are evaluation and evaluation-details Dagster assets."""

import logging
import os
from typing import Optional

import dlt
from dlt.sources.rest_api import RESTAPIConfig, rest_api_resources

from sharkninja.defs.zoom import common, constants
from sharkninja.zoom import _constants


@dlt.source
def evaluations_source(
    account_id: str = "",
    client_id: str = "",
    client_secret: str = "",
    start_date: str = "",
    end_date: str = "",
    logger: Optional[logging.Logger] = None,
):
    """Zoom source for evaluation and evaluation details endpoints"""
    access_token_url = f"{_constants.BASE_URL}/oauth/token"
    if not logger:
        logger = logging.getLogger("dlt")

    logger.debug(
        "Creating RESTAPIConfig object for data from %s to %s",
        start_date,
        end_date,
    )

    config: RESTAPIConfig = {
        "client": {
            "base_url": _constants.BASE_URL + _constants.VERSION,
            "auth": common.OAuth2ClientCredentialsHTTPBasic(
                access_token_url=access_token_url,
                client_id=client_id,
                client_secret=client_secret,
                access_token_request_data={
                    "account_id": account_id,
                    "grant_type": "account_credentials",
                },
            ),
            "paginator": constants.PAGINATOR,
        },
        "resource_defaults": {
            "max_table_nesting": constants.DEFAULT_MAX_TABLE_NESTING
        },
        "resources": [
            {
                "name": "evaluations",
                "endpoint": {
                    "path": "qm/evaluation",
                    "data_selector": "data",
                    "params": {
                        "from": f"{start_date}T00:00:00Z",
                        "to": f"{end_date}T23:59:59Z",
                        "page_size": constants.PAGE_SIZE,
                    },
                },
            },
            {
                "name": "evaluation_details_from_evaluations",
                "endpoint": {
                    "path": "qm/evaluation/{evaluation_id}",
                    "paginator": None,
                    "data_selector": "scorecard",
                    "params": {
                        "evaluation_id": {
                            "type": "resolve",
                            "resource": "evaluations",
                            "field": "id",
                        }
                    },
                    "response_actions": [
                        {"status_code": 404, "action": "ignore"}
                    ],
                },
                "include_from_parent": ["id"],
            },
        ],
    }

    yield from rest_api_resources(config)


evaluation_source = evaluations_source()
evaluation_pipeline = dlt.pipeline(
    pipeline_name="zoom_dlt_pipeline",
    destination="snowflake",
    dataset_name="zoom",
)
