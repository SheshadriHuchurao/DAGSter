"""In this module are helpers related to DBT"""

import requests

import dagster


def trigger_dbt_job_run(context, job_id):
    """Triggers a DBT job run via the API.
    Args:
        context: The Dagster context.
        job_id: The ID of the DBT job to run.
    """
    api_key = dagster.EnvVar("NEW_HORIZONS_DBT_API_KEY").get_value()
    res = requests.post(
        url=f"https://cloud.getdbt.com/api/v2/accounts/182588/jobs/{job_id}/run/",
        headers={
            "Authorization": f"Token {api_key}",
            "Content-Type": "application/json",
        },
        json={"cause": "Triggered via Dagster"},
        timeout=(10, 20),
    )
    context.log.info(f"DBT Post response: {res.json()}")
