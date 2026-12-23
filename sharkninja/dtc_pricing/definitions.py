"""In this module is an object which contains Dagster definitions."""

from typing import Final

import botocore
from dagster_aws import s3
from office365.runtime import client_request_exception

import dagster
from sharkninja.common import constants, env_id, sftp, share_point, utils
from sharkninja.dtc_pricing import _config, _constants
from sharkninja.dtc_pricing.assets import promo, sr_and_employee

_TRIGGER_FILE_NAME: Final = "generate_price_spans.yml"


_asset_loader = utils.AssetLoader(_constants.DTC_PRICING)
_promo_assets = _asset_loader.load(promo)
_sr_and_employee_assets = _asset_loader.load(sr_and_employee)


def _define_asset_job(
    job_name_end: str, assets: list[dagster.AssetsDefinition]
) -> (
    dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
):
    return utils.define_asset_job(_constants.DTC_PRICING, job_name_end, assets)


_promo_job = _define_asset_job("promo", _promo_assets)
_sr_and_employee_job = _define_asset_job(
    "sr_and_employee", _sr_and_employee_assets
)


@dagster.sensor(
    job=_promo_job,
    default_status=env_id.default_sensor_status,
    minimum_interval_seconds=120,
)
def dtc_pricing_promo(
    context: dagster.SensorEvaluationContext,
    share_point_resource: share_point.Resource,
) -> dagster.RunRequest | dagster.SkipReason:
    """Returns a run request or skip reason."""
    try:
        general_folder_contents = (
            share_point_resource.get_general_folder_contents(
                _constants.SHARE_POINT_SITE_NAME
            )
        )
        promo_folder = share_point.get_item(
            general_folder_contents, _constants.ASSORTMENT_AND_PROMO
        )
        promo_folder_contents = promo_folder.get_files().execute_query()
    except client_request_exception.ClientRequestException as error:
        return dagster.SkipReason(
            f"Error interacting with SharePoint: {error}"
        )
    names = [x.name for x in promo_folder_contents]
    if _TRIGGER_FILE_NAME in names:
        file = share_point.get_item(promo_folder_contents, _TRIGGER_FILE_NAME)
        try:
            promo_config = _config.from_yaml_file(context.log, file)
        except _config.ConfigError:
            context.log.exception("Error parsing config file")
            raise
        finally:
            file.delete_object().execute_query()
        return dagster.RunRequest(
            run_config=_config.make_run_config(promo_config)
        )
    return dagster.SkipReason("No trigger file found in SharePoint folder")


@dagster.sensor(
    job=_sr_and_employee_job,
    default_status=env_id.default_sensor_status,
    # It is expected that the source data file is updated no more than once per
    # day.
    minimum_interval_seconds=constants.FIFTEEN_MINUTES,
)
def dtc_pricing_sr_and_employee(
    s3_resource: s3.S3Resource,
) -> dagster.RunRequest | dagster.SkipReason:
    """Returns a run request or skip reason."""
    s3_client = s3_resource.get_client()
    try:
        head = s3_client.head_object(
            Bucket=_constants.S3_BUCKET,
            Key=_constants.SR_AND_EMPLOYEE_S3_KEY,
        )
    except botocore.exceptions.ClientError as error:
        return dagster.SkipReason(str(error))
    return dagster.RunRequest(run_key=head["LastModified"].isoformat())


defs = dagster.Definitions(
    assets=[
        *_promo_assets,
        *_sr_and_employee_assets,
    ],
    resources={
        "share_point_resource": share_point.Resource(
            tenant_id=dagster.EnvVar("DTC_TENANT_ID"),
            client_id=dagster.EnvVar("DTC_CLIENT_ID"),
            client_secret=dagster.EnvVar("DTC_CLIENT_SECRET"),
        ),
        "dtc_na_sftp_resource": sftp.Resource(
            host=dagster.EnvVar("DTC_SFTP_HOST"),
            username=dagster.EnvVar("DTC_NA_SFTP_USER"),
            password=dagster.EnvVar("DTC_NA_SFTP_PASSWORD"),
        ),
    },
    jobs=[
        _promo_job,
        _sr_and_employee_job,
    ],
    sensors=[dtc_pricing_promo, dtc_pricing_sr_and_employee],
)
