"""Dagster definitions for the retailer POS returns module."""

import dagster
from sharkninja.common import env_id, sftp, utils
from sharkninja.retailer_pos_returns import (
    _common,
    _constants,
)
from sharkninja.retailer_pos_returns.assets import (
    costco_ca,
    costco_us,
    ctc,
    home_depot,
    sams_club,
    target,
    walmart_canada,
    walmart_us,
)

_asset_loader = utils.AssetLoader(_constants.DOMAIN)


def _define_asset_job(
    job_name_end: str, assets: list[dagster.AssetsDefinition]
) -> (
    dagster._core.definitions.unresolved_asset_job_definition.UnresolvedAssetJobDefinition
):
    """Defines an asset job."""
    return utils.define_asset_job(_constants.DOMAIN, job_name_end, assets)


_costco_us_assets = _asset_loader.load(costco_us)
_costco_us_job = _define_asset_job("costco_us", _costco_us_assets)
_costco_ca_assets = _asset_loader.load(costco_ca)
_costco_ca_job = _define_asset_job("costco_ca", _costco_ca_assets)
_walmart_us_assets = _asset_loader.load(walmart_us)
_walmart_us_job = _define_asset_job("walmart_us", _walmart_us_assets)
_walmart_canada_assets = _asset_loader.load(walmart_canada)
_walmart_canada_job = _define_asset_job(
    "walmart_canada", _walmart_canada_assets
)
_home_depot_assets = _asset_loader.load(home_depot)
_home_depot_job = _define_asset_job("home_depot", _home_depot_assets)
_target_assets = _asset_loader.load(target)
_target_job = _define_asset_job("target", _target_assets)
_sams_club_assets = _asset_loader.load(sams_club)
_sams_club_job = _define_asset_job("sams_club", _sams_club_assets)
_ctc_assets = _asset_loader.load(ctc)
_ctc_job = _define_asset_job("ctc", _ctc_assets)


@dagster.sensor(
    job=_costco_us_job,
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=env_id.default_sensor_status,
)
def retailer_pos_returns_costco_us_sensor(
    context: dagster.SensorEvaluationContext,
    retailer_pos_returns_sftp: sftp.Resource,
) -> dagster.SensorResult:
    """Detects new Costco US files on the SFTP server."""
    return _detect_files(context, retailer_pos_returns_sftp, costco_us.config)


@dagster.sensor(
    job=_costco_ca_job,
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=env_id.default_sensor_status,
)
def retailer_pos_returns_costco_ca_sensor(
    context: dagster.SensorEvaluationContext,
    retailer_pos_returns_sftp: sftp.Resource,
) -> dagster.SensorResult:
    """Detects new Costco CA files on the SFTP server."""
    return _detect_files(context, retailer_pos_returns_sftp, costco_ca.config)


@dagster.sensor(
    job=_walmart_us_job,
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=env_id.default_sensor_status,
)
def retailer_pos_returns_walmart_us_sensor(
    context: dagster.SensorEvaluationContext,
    retailer_pos_returns_sftp: sftp.Resource,
) -> dagster.SensorResult:
    """Detects new Walmart US files on the SFTP server."""
    return _detect_files(context, retailer_pos_returns_sftp, walmart_us.config)


@dagster.sensor(
    job=_walmart_canada_job,
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=env_id.default_sensor_status,
)
def retailer_pos_returns_walmart_canada_sensor(
    context: dagster.SensorEvaluationContext,
    retailer_pos_returns_sftp: sftp.Resource,
) -> dagster.SensorResult:
    """Detects new Walmart Canada files on the SFTP server."""
    return _detect_files(
        context, retailer_pos_returns_sftp, walmart_canada.config
    )


@dagster.sensor(
    job=_home_depot_job,
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=env_id.default_sensor_status,
)
def retailer_pos_returns_home_depot_sensor(
    context: dagster.SensorEvaluationContext,
    retailer_pos_returns_sftp: sftp.Resource,
) -> dagster.SensorResult:
    """Detects new Home Depot files on the SFTP server."""
    return _detect_files(context, retailer_pos_returns_sftp, home_depot.config)


@dagster.sensor(
    job=_target_job,
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=env_id.default_sensor_status,
)
def retailer_pos_returns_target_sensor(
    context: dagster.SensorEvaluationContext,
    retailer_pos_returns_sftp: sftp.Resource,
) -> dagster.SensorResult:
    """Detects new Target files on the SFTP server."""
    return _detect_files(context, retailer_pos_returns_sftp, target.config)


@dagster.sensor(
    job=_sams_club_job,
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=env_id.default_sensor_status,
)
def retailer_pos_returns_sams_club_sensor(
    context: dagster.SensorEvaluationContext,
    retailer_pos_returns_sftp: sftp.Resource,
) -> dagster.SensorResult:
    """Detects new Sam's Club files on the SFTP server."""
    # On 2026-11-12 via Microsoft Teams, Gavin Spadano confirmed that all the
    # older (not YTD) Sam's club files should be ignored
    # <https://teams.microsoft.com/l/message/19:meeting_YWU3ZmJjMTQtZjU4MC00NDllLWJiNmUtZjQ2MWE3NmJhMWRh@thread.v2/1794519976975?context=%7B%22contextType%22%3A%22chat%22%7D>
    return _detect_files(
        context, retailer_pos_returns_sftp, sams_club.config, "YTD"
    )


@dagster.sensor(
    job=_ctc_job,
    minimum_interval_seconds=_constants.SENSOR_INTERVAL_SECONDS,
    default_status=env_id.default_sensor_status,
)
def retailer_pos_returns_ctc_sensor(
    context: dagster.SensorEvaluationContext,
    retailer_pos_returns_sftp: sftp.Resource,
) -> dagster.SensorResult:
    """Detects new CTC files on the SFTP server."""
    return _detect_files(context, retailer_pos_returns_sftp, ctc.config)


def _detect_files(
    context: dagster.SensorEvaluationContext,
    sftp_resource: sftp.Resource,
    config: _common.Config,
    required_substring: str | None = None,
) -> dagster.SensorResult:
    sftp_client = sftp_resource.get_client()
    try:
        all_file_names = sftp_client.listdir(str(config.sftp_dir))
    finally:
        sftp.close_client(context.log, sftp_client)
    context.log.info(f"Found files: {all_file_names}")
    if required_substring is not None:
        file_names = [
            name for name in all_file_names if required_substring in name
        ]
        context.log.info(f"Retained files: {file_names}")
    else:
        file_names = all_file_names
    return dagster.SensorResult(
        run_requests=[
            dagster.RunRequest(run_key=name, partition_key=name)
            for name in file_names
        ],
        dynamic_partitions_requests=[
            config.partitions_def.build_add_request(file_names)
        ],
    )


defs = dagster.Definitions(
    assets=[
        *_costco_us_assets,
        *_costco_ca_assets,
        *_ctc_assets,
        *_walmart_us_assets,
        *_walmart_canada_assets,
        *_home_depot_assets,
        *_target_assets,
        *_sams_club_assets,
    ],
    resources={
        "retailer_pos_returns_sftp": sftp.Resource(
            host=dagster.EnvVar("retailer_pos_returns_sftp_url"),
            username=dagster.EnvVar("retailer_pos_returns_sftp_user"),
            password=dagster.EnvVar("retailer_pos_returns_sftp_pass"),
        ),
    },
    jobs=[
        _costco_us_job,
        _costco_ca_job,
        _walmart_us_job,
        _walmart_canada_job,
        _home_depot_job,
        _target_job,
        _sams_club_job,
        _ctc_job,
    ],
    sensors=[
        retailer_pos_returns_costco_us_sensor,
        retailer_pos_returns_costco_ca_sensor,
        retailer_pos_returns_walmart_us_sensor,
        retailer_pos_returns_walmart_canada_sensor,
        retailer_pos_returns_home_depot_sensor,
        retailer_pos_returns_target_sensor,
        retailer_pos_returns_sams_club_sensor,
        retailer_pos_returns_ctc_sensor,
    ],
)
