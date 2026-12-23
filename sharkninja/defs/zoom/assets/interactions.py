import logging
import os
from typing import Optional

import dlt
from dlt.sources.helpers import requests
from dlt.sources.helpers.rest_client import RESTClient

from sharkninja.defs.zoom import common, constants


@dlt.source
def interactions_source(
    account_id: str = "",
    client_id: str = "",
    client_secret: str = "",
    start_date: str = "",
    end_date: str = "",
    logger: Optional[logging.Logger] = None,
):
    if not logger:
        logger = logging.getLogger("dlt")

    zoom_client = RESTClient(
        base_url=constants.BASE_URL + constants.VERSION,
        auth=common.OAuth2ClientCredentialsHTTPBasic(
            access_token_url=constants.ACCESS_TOKEN_URL,
            client_id=client_id,
            client_secret=client_secret,
            access_token_request_data={
                "account_id": account_id,
                "grant_type": "account_credentials",
            },
            default_token_expiration=3540,
        ),
        paginator=constants.PAGINATOR,
        session=requests.Client(
            status_codes=(401, 429, *range(500, 600)), request_max_attempts=10
        ).session,
        config=constants.RUNTIME_CONFIG,
    )

    @dlt.resource(max_table_nesting=constants.DEFAULT_MAX_TABLE_NESTING)
    def get_interactions():
        logger.info(
            "Beginning pagination of interactions from %s to %s",
            start_date,
            end_date,
        )
        # we need to use yield here instead of yield from
        # in order to parallelize the next step
        # pylint:disable=use-yield-from
        for page in zoom_client.paginate(
            path="qm/interactions",
            data_selector="interactions",
            params={
                "from": f"{start_date}T00:00:00Z",
                "page_size": constants.PAGE_SIZE,
                "to": f"{end_date}T23:59:59Z",
            },
        ):
            yield page
        # pylint:enable=use-yield-from

    @dlt.transformer(
        name="evaluation_details_from_interactions",
        max_table_nesting=constants.DEFAULT_MAX_TABLE_NESTING,
    )
    def get_evaluations(get_interactions_item):

        @dlt.defer
        def _get_evals(interaction):
            evaluations = interaction["interaction_info"].get("evaluations")
            scorecards = []
            evaluation_ids = [
                evaluation.get("evaluation_id") for evaluation in evaluations
            ]
            logger.debug("Looping through evaluation ids: %s", evaluation_ids)
            for evaluation_id in evaluation_ids:
                response = zoom_client.get(
                    path=f"qm/evaluation/{evaluation_id}"
                )
                response_json = response.json().get("scorecard")
                if response_json:
                    response_json["_EVALUATION_ID"] = evaluation_id
                    scorecards.append(response_json)
            return scorecards

        for interaction in get_interactions_item:
            yield _get_evals(interaction=interaction)

    yield from [
        (
            get_interactions.add_filter(
                lambda interaction: isinstance(
                    interaction["interaction_info"].get("evaluations"), list
                )
                and len(interaction["interaction_info"].get("evaluations")) > 0
            )
            | get_evaluations
        )
    ]


interaction_source = interactions_source()
interaction_pipeline = dlt.pipeline(
    pipeline_name="zoom_dlt_interactions_pipeline",
    destination="snowflake",
    dataset_name="zoom",
)
