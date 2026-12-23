import requests
from requests.auth import HTTPBasicAuth

from dagster import AssetExecutionContext, EnvVar, asset


# There is a known defect with oracle that causes an inaccurate updated_at time on certain extracts
# We have raised the issue to oracle support, but in the interim need accurate data
# The incorrect updated_at time prevents fivetran from syncing accurately
# Therefore, we are creating this job that will trigger a historical resync of this table twice daily
# Which will circuvent the issue.
@asset(group_name="fivetran_assets")
def trigger_resync(context: AssetExecutionContext) -> None:
    """Triggers fivetran table DeliveryLineAssignmentExtractPVO on oracle_prod_po to resync https://fivetran.com/dashboard/connectors/jaywalker_erratic/schema?groupId=ligature_monstrous&service=oracle_fusion_cloud_apps_fscm"""

    is_prod = EnvVar("CURRENT_ENVIRONMENT").get_value() == "PROD"
    context.log.info(f"Is prod: {is_prod}")
    # https://fivetran.com/dashboard/connectors/jaywalker_erratic
    url = (
        "https://api.fivetran.com/v1/connectors/jaywalker_erratic/resync"
        if is_prod
        else "https://api.fivetran.com/v1/connectors/cultivator_suggestion/resync"
    )
    api_key = str(EnvVar("FIVETRAN_API_KEY").get_value())
    api_secret = str(EnvVar("FIVETRAN_API_SECRET").get_value())
    auth = HTTPBasicAuth(api_key, api_secret)
    payload = (
        {
            "scope": {
                "ScmExtract_WshBiccExtract": [
                    "DeliveryLineAssignmentExtractPVO"
                ]
            }
        }
        if is_prod
        else {"scope": {"EMAIL": ["EPOS_HARRODS"]}}
    )

    headers = {
        "Accept": "application/json;version=2",
        "Authorization": f"Bearer {api_key}:{api_secret}",
        "content-type": "application/json",
    }

    response = requests.request(
        "POST", url, json=payload, headers=headers, auth=auth
    )
    context.log.info(f"API response: {response.text}")
    response.raise_for_status()
