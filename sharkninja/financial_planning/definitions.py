"""
In this module is an object containing 3PL Dagster definitions.
"""

# pylint: disable=R0801
import logging
import pathlib
import re
import time
from collections.abc import Iterator
from datetime import datetime
from typing import Final, Optional

import dagster
from sharkninja.common import env_id, sftp, utils
from sharkninja.financial_planning import _constants as fp_constant
from sharkninja.financial_planning.assets import (
    _sftp_workbook,
)
from sharkninja.financial_planning.assets import (
    container_quantity as container_quantity_asset,
)
from sharkninja.financial_planning.assets import (
    emea_sales_volume as emea_sales_volume_asset,
)
from sharkninja.financial_planning.assets import (
    fpo_supplier as fpo_supplier_asset,
)
from sharkninja.financial_planning.assets import (
    fpo_supplier_allocation as fpo_supplier_allocation_asset,
)
from sharkninja.financial_planning.assets import (
    fx_rate_assumptions,
)
from sharkninja.financial_planning.assets import (
    global_temp_discount as global_temp_discount_asset,
)
from sharkninja.financial_planning.assets import (
    landed_cost_assumptions,
)
from sharkninja.financial_planning.assets import (
    latam_sales_volume as latam_sales_volume_asset,
)
from sharkninja.financial_planning.assets import (
    na_direct_sales_volume as na_direct_sales_volume_asset,
)
from sharkninja.financial_planning.assets import (
    na_retail_sales_volume as na_retail_sales_volume_asset,
)
from sharkninja.financial_planning.assets import (
    non_srm_item_cost as non_srm_cost_asset,
)
from sharkninja.financial_planning.assets import (
    srm_item_cost as srm_item_cost_asset,
)

_FIVE_MINUTES: Final[int] = 60 * 5
_DEFAULT_RETRY_TAGS: Final[dict[str, object]] = {
    "dagster/max_retries": 2,
    "dagster/retry_strategy": "ALL_STEPS",
}
# A workbook is read only when its upload has had this long to finish, so a
# partly uploaded file is not loaded.
_UPLOAD_SETTLE_SECONDS: Final = 120

_asset_loader = utils.AssetLoader(fp_constant.FINANCIAL_PLANNING)
_srm_item_cost_assets = _asset_loader.load(srm_item_cost_asset)
_fpo_supplier_assets = _asset_loader.load(fpo_supplier_asset)
_fpo_supplier_allocation_assets = _asset_loader.load(
    fpo_supplier_allocation_asset
)
_global_temp_discount_asset = _asset_loader.load(global_temp_discount_asset)

_na_retail_sales_volume_asset = _asset_loader.load(
    na_retail_sales_volume_asset
)
_na_direct_sales_volume_asset = _asset_loader.load(
    na_direct_sales_volume_asset
)
_emea_sales_volume_asset = _asset_loader.load(emea_sales_volume_asset)
_latam_sales_volume_asset = _asset_loader.load(latam_sales_volume_asset)
_container_quantity_asset = _asset_loader.load(container_quantity_asset)
_non_srm_cost_asset = _asset_loader.load(non_srm_cost_asset)
_landed_cost_assets = _asset_loader.load(landed_cost_assumptions)
_fx_rate_assets = _asset_loader.load(fx_rate_assumptions)

# pylint: disable=assignment-from-no-return
_fpo_supplier_job = dagster.define_asset_job(
    name=str(fpo_supplier_asset.DATA_SET_DEF.data_set_name),
    selection=_fpo_supplier_assets,
    tags=_DEFAULT_RETRY_TAGS,
)

_srm_item_cost_job = dagster.define_asset_job(
    name=str(srm_item_cost_asset.DATA_SET_DEF.data_set_name),
    selection=_srm_item_cost_assets,
    tags=_DEFAULT_RETRY_TAGS,
)

_fpo_supplier_allocation_job = dagster.define_asset_job(
    name=str(fpo_supplier_allocation_asset.DATA_SET_DEF.data_set_name),
    selection=_fpo_supplier_allocation_assets,
    tags=_DEFAULT_RETRY_TAGS,
)

_sales_volume_na_retail_job = dagster.define_asset_job(
    name=str(na_retail_sales_volume_asset.DATA_SET_DEF.data_set_name),
    selection=_na_retail_sales_volume_asset,
    tags=_DEFAULT_RETRY_TAGS,
)

_global_temp_discount_job = dagster.define_asset_job(
    name=str(global_temp_discount_asset.DATA_SET_DEF.data_set_name),
    selection=_global_temp_discount_asset,
    tags=_DEFAULT_RETRY_TAGS,
)

_sales_volume_na_direct_job = dagster.define_asset_job(
    name=str(na_direct_sales_volume_asset.DATA_SET_DEF.data_set_name),
    selection=_na_direct_sales_volume_asset,
    tags=_DEFAULT_RETRY_TAGS,
)

_sales_volume_emea_job = dagster.define_asset_job(
    name=str(emea_sales_volume_asset.DATA_SET_DEF.data_set_name),
    selection=_emea_sales_volume_asset,
    tags=_DEFAULT_RETRY_TAGS,
)

_sales_volume_latam_job = dagster.define_asset_job(
    name=str(latam_sales_volume_asset.DATA_SET_DEF.data_set_name),
    selection=_latam_sales_volume_asset,
    tags=_DEFAULT_RETRY_TAGS,
)

_container_quantity_job = dagster.define_asset_job(
    name=str(container_quantity_asset.DATA_SET_DEF.data_set_name),
    selection=_container_quantity_asset,
    tags=_DEFAULT_RETRY_TAGS,
)

_non_srm_cost_job = dagster.define_asset_job(
    name=str(non_srm_cost_asset.DATA_SET_DEF.data_set_name),
    selection=_non_srm_cost_asset,
    tags=_DEFAULT_RETRY_TAGS,
)


# pylint: enable=assignment-from-no-return
def _list_dir_with_mtime(
    logger: logging.Logger,
    sftp_resource: sftp.Resource,
    directory: pathlib.Path,
) -> list[tuple[str, int]]:
    """Return [(filename, mtime)] from SFTP directory."""
    logger.info(f'Checking directory "{directory}"')
    sftp_client = sftp_resource.get_client()
    try:
        sftp_client.chdir(str(directory))
        entries = sftp_client.listdir_attr(".")
    finally:
        sftp.close_client(logger, sftp_client)
    return [(e.filename, int(getattr(e, "st_mtime", 0) or 0)) for e in entries]


def _pick_latest_file(
    logger: logging.Logger,
    files: list[tuple[str, int]],
    pattern: str,
) -> Optional[tuple[str, int]]:
    """Filter by regex (match) and pick most recent by mtime."""

    regex = re.compile(pattern)
    candidates = [(f, t) for (f, t) in files if regex.match(f)]

    if not candidates:
        logger.info(f"No files matched pattern: {pattern}")
        return None

    latest_name, latest_mtime = max(candidates, key=lambda x: x[1])
    logger.info(
        f'Selected latest file: "{latest_name}" (mtime={latest_mtime})'
    )
    return latest_name, latest_mtime


# One job for each workbook, so a workbook that fails or is not delivered
# does not stop the others.
_WORKBOOK_SPECS: Final = (
    *landed_cost_assumptions.SPECS,
    *fx_rate_assumptions.SPECS,
)
_workbook_jobs = [
    utils.define_asset_job(
        fp_constant.FINANCIAL_PLANNING,
        spec.table,
        dagster.AssetSelection.assets(*spec.asset_keys),
        extra_tags={
            key: str(value) for key, value in _DEFAULT_RETRY_TAGS.items()
        },
    )
    for spec in _WORKBOOK_SPECS
]


# One sensor for all workbooks, so each tick lists the SFTP directory once.
@dagster.sensor(
    jobs=_workbook_jobs,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def sftp_workbook_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for a new delivery of each workbook."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        _sftp_workbook.SFTP_DIRECTORY,
    )
    waiting = []
    for spec, job in zip(_WORKBOOK_SPECS, _workbook_jobs):
        # One run of a workbook at a time, so a run counts only its own load.
        if utils.skip_reason_if_job_running(context, job.name):
            waiting.append(f"`{job.name}` is still running")
            continue
        latest_file = _pick_latest_file(context.log, files, spec.file_pattern)
        if not latest_file:
            waiting.append(f"no `{spec.file_name}`")
            continue
        file_name, mtime = latest_file
        if time.time() - mtime < _UPLOAD_SETTLE_SECONDS:
            waiting.append(f"`{file_name}` can still be uploading")
            continue
        # The modification time is in the key, so a file delivered again
        # under the same name is loaded again.
        yield dagster.RunRequest(
            job_name=job.name,
            run_key=f"{spec.table}:{file_name}:{mtime}",
            tags={
                _sftp_workbook.SOURCE_FILE_TAG: file_name,
                _sftp_workbook.SOURCE_MTIME_TAG: str(mtime),
            },
        )
    if waiting:
        context.log.info(f"Not loaded this tick: {'; '.join(waiting)}")


# A workbook that is not delivered again fails its table's freshness check,
# which is how a gap in the deliveries is flagged.
_workbook_freshness_checks = dagster.build_last_update_freshness_checks(
    assets=[spec.asset_keys[-1] for spec in _WORKBOOK_SPECS],
    lower_bound_delta=fp_constant.WORKBOOK_DELIVERY_GAP,
)
_workbook_freshness_sensor = dagster.build_sensor_for_freshness_checks(
    freshness_checks=_workbook_freshness_checks,
    name="sftp_workbook_freshness_sensor",
    default_status=env_id.default_sensor_status,
)


# ----------------------------
# Sensors
# ----------------------------
@dagster.sensor(
    job=_fpo_supplier_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def fpo_supplier_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for supplier files."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        fpo_supplier_asset.SFTP_DIRECTORY,
    )

    # Updated: don't rely on timestamp in name; just match expected file pattern
    latest_file = _pick_latest_file(
        context.log,
        files,
        r"^FPO_Supplier_File.*\.xlsx$",
    )

    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_fpo_supplier_job.name,
        run_key=f"fpo:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"fpo_supplier_source_file": last_file_name},
    )


@dagster.sensor(
    job=_fpo_supplier_allocation_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def fpo_supplier_allocation_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for supplier allocation files (same file pattern as supplier)."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        fpo_supplier_asset.SFTP_DIRECTORY,
    )

    # Updated: don't rely on timestamp in name; just match expected file pattern
    latest_file = _pick_latest_file(
        context.log,
        files,
        r"^FPO_Supplier_File.*\.xlsx$",
    )
    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_fpo_supplier_allocation_job.name,
        run_key=f"fpo_alloc:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"fpo_supplier_source_file": last_file_name},
    )


@dagster.sensor(
    job=_srm_item_cost_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def srm_item_cost_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for item production cost files."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        srm_item_cost_asset.SFTP_DIRECTORY,
    )

    # Updated: don't parse timestamp for partition; just match expected file pattern
    latest_file = _pick_latest_file(
        context.log,
        files,
        r"^SRM_Item_Cost_File.*\.xlsx$",
    )
    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_srm_item_cost_job.name,
        run_key=f"item_cost:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"srm_item_cost_source_file": last_file_name},
    )


@dagster.sensor(
    job=_sales_volume_na_retail_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def sales_volume_na_retail_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for NA retail sales volume files."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        na_retail_sales_volume_asset.SFTP_DIRECTORY,
    )

    latest_file = _pick_latest_file(
        context.log,
        files,
        r"^NA Retail Sales Volume.*\.xlsx$",
    )
    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_sales_volume_na_retail_job.name,
        run_key=f"sales_volume_na_retail:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"na_retail_sales_source_file": last_file_name},
    )


@dagster.sensor(
    job=_sales_volume_na_direct_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def sales_volume_na_direct_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for NA direct sales volume files."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        na_direct_sales_volume_asset.SFTP_DIRECTORY,
    )

    latest_file = _pick_latest_file(
        context.log,
        files,
        r"^NA Direct Sales Volume.*\.xlsx$",
    )
    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_sales_volume_na_direct_job.name,
        run_key=f"sales_volume_na_direct:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"na_direct_sales_source_file": last_file_name},
    )


@dagster.sensor(
    job=_sales_volume_emea_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def sales_volume_emea_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for EMEA sales volume files."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        emea_sales_volume_asset.SFTP_DIRECTORY,
    )

    latest_file = _pick_latest_file(
        context.log,
        files,
        r"^EMEA Sales Volume.*\.xlsx$",
    )
    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_sales_volume_emea_job.name,
        run_key=f"sales_volume_emea:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"emea_sales_source_file": last_file_name},
    )


@dagster.sensor(
    job=_sales_volume_latam_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def sales_volume_latam_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for LATAM sales volume files."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        latam_sales_volume_asset.SFTP_DIRECTORY,
    )

    latest_file = _pick_latest_file(
        context.log,
        files,
        r"^LATAM Sales Volume.*\.xlsx$",
    )
    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_sales_volume_latam_job.name,
        run_key=f"sales_volume_latam:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"latam_sales_source_file": last_file_name},
    )


@dagster.sensor(
    job=_global_temp_discount_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def global_temp_discount_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for Global Temp discount files."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        global_temp_discount_asset.SFTP_DIRECTORY,
    )

    # Pick the most recent "Global Temporary Discount" Excel file by mtime.
    latest_file = _pick_latest_file(
        context.log, files, r"^Global Temporary Discount.*\.xlsx$"
    )

    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_global_temp_discount_job.name,
        run_key=f"global_temp_discount:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"global_temp_disc_source_file": last_file_name},
    )


@dagster.sensor(
    job=_container_quantity_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def container_quantity_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for Container Quantity files."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        container_quantity_asset.SFTP_DIRECTORY,
    )

    # No specific pattern provided; mtime-based latest of anything.
    latest_file = _pick_latest_file(
        context.log, files, r"^America Landed Cost Assumption.*\.xlsx$"
    )
    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_container_quantity_job.name,
        run_key=f"container_quantity:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"container_qty_source_file": last_file_name},
    )


@dagster.sensor(
    job=_non_srm_cost_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def non_srm_cost_sensor(
    context: dagster.SensorEvaluationContext,
    finance_planning_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for non SRM cost files."""
    files = _list_dir_with_mtime(
        context.log,
        finance_planning_sftp_resource,
        non_srm_cost_asset.SFTP_DIRECTORY,
    )

    # No specific pattern provided; mtime-based latest of anything.
    latest_file = _pick_latest_file(
        context.log, files, r"^Non-SRM Costs.*\.xlsx$"
    )
    if not latest_file:
        return

    last_file_name, last_file_mtime = latest_file

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_non_srm_cost_job.name,
        run_key=f"non_srm_cost:{last_file_name}:{last_file_mtime}",
        partition_key=partition_date,
        tags={"non_srm_cost_source_file": last_file_name},
    )


defs = dagster.Definitions(
    assets=[
        *_fpo_supplier_assets,
        *_fpo_supplier_allocation_assets,
        *_srm_item_cost_assets,
        *_na_retail_sales_volume_asset,
        *_na_direct_sales_volume_asset,
        *_emea_sales_volume_asset,
        *_latam_sales_volume_asset,
        *_global_temp_discount_asset,
        *_container_quantity_asset,
        *_non_srm_cost_asset,
        *_landed_cost_assets,
        *_fx_rate_assets,
    ],
    asset_checks=_workbook_freshness_checks,
    resources={
        "finance_planning_sftp_resource": sftp.Resource(
            host="usftp.sharkninja.com",
            username=dagster.EnvVar("FINANCE_PLANNING_SFTP_USER"),
            password=dagster.EnvVar("FINANCE_PLANNING_SFTP_PASSWORD"),
        ),
    },
    jobs=[
        _fpo_supplier_job,
        _fpo_supplier_allocation_job,
        _srm_item_cost_job,
        _sales_volume_na_retail_job,
        _sales_volume_emea_job,
        _sales_volume_latam_job,
        _sales_volume_na_direct_job,
        _global_temp_discount_job,
        _container_quantity_job,
        _non_srm_cost_job,
        *_workbook_jobs,
    ],
    sensors=[
        fpo_supplier_sensor,
        fpo_supplier_allocation_sensor,
        srm_item_cost_sensor,
        sales_volume_emea_sensor,
        sales_volume_latam_sensor,
        sales_volume_na_direct_sensor,
        sales_volume_na_retail_sensor,
        global_temp_discount_sensor,
        container_quantity_sensor,
        non_srm_cost_sensor,
        sftp_workbook_sensor,
        _workbook_freshness_sensor,
    ],
)


def _extract_timestamp(file_name: str) -> str:
    """Extracts the timestamp from a Barrett inventory file name."""
    path = pathlib.Path(file_name)
    stem_parts = path.stem.split("_")
    if len(stem_parts) != 3:
        raise ValueError(f"Unexpected file name format: {file_name}")
    return stem_parts[-1]
