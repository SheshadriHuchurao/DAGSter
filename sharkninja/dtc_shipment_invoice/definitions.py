"""
In this module is an object containing DTC Shipment & Invoice Dagster definitions.
"""

# pylint: disable=R0801
import logging
import pathlib
import re
from collections.abc import Iterator
from datetime import datetime
from typing import Final, Optional

import dagster
from sharkninja.common import env_id, sftp, utils
from sharkninja.dtc_shipment_invoice import _constants as dtc_ship_constant
from sharkninja.dtc_shipment_invoice.assets import (
    purolator_shipment_invoice as purolator_invoice_asset,
)

_FIVE_MINUTES: Final[int] = 60 * 5

_asset_loader = utils.AssetLoader(dtc_ship_constant.DTC_SHIPMENT_INVOICE)
_purolator_invoice_assets = _asset_loader.load(purolator_invoice_asset)

# pylint: disable=assignment-from-no-return
_purolator_invoice_job = dagster.define_asset_job(
    name=str(purolator_invoice_asset.DATA_SET_DEF.data_set_name),
    selection=_purolator_invoice_assets,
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
    sftp_client.chdir(str(directory))

    entries = sftp_client.listdir_attr(".")
    return [(e.filename, int(getattr(e, "st_mtime", 0) or 0)) for e in entries]


def _pick_latest_file(
    logger: logging.Logger,
    files: list[tuple[str, int]],
    pattern: str,
) -> Optional[str]:
    """Filter by regex (match) and pick most recent by mtime."""
    regex = re.compile(pattern, re.IGNORECASE)
    candidates = [(f, t) for (f, t) in files if regex.match(f)]

    if not candidates:
        logger.info(f"No files matched pattern: {pattern}")
        return None

    latest_name, latest_mtime = max(candidates, key=lambda x: x[1])
    logger.info(
        f'Selected latest file: "{latest_name}" (mtime={latest_mtime})'
    )
    return latest_name


@dagster.sensor(
    job=_purolator_invoice_job,
    minimum_interval_seconds=_FIVE_MINUTES,
    default_status=env_id.default_sensor_status,
)
def purolator_invoice_sensor(
    context: dagster.SensorEvaluationContext,
    dtc_shipment_invoice_sftp_resource: sftp.Resource,
) -> Iterator[dagster.RunRequest]:
    """Checks the SFTP site for purolator files."""
    files = _list_dir_with_mtime(
        context.log,
        dtc_shipment_invoice_sftp_resource,
        purolator_invoice_asset.SFTP_DIRECTORY,
    )

    last_file_name = _pick_latest_file(
        context.log,
        files,
        r"^INCSV.*\.csv$",
    )
    if not last_file_name:
        return

    partition_date = datetime.now().strftime("%Y-%m-%d")
    yield dagster.RunRequest(
        job_name=_purolator_invoice_job.name,
        run_key=f"purolator:{last_file_name}",
        partition_key=partition_date,
        tags={"purolator_invoice_source_file": last_file_name},
    )


defs = dagster.Definitions(
    assets=[
        *_purolator_invoice_assets,
    ],
    resources={
        "dtc_shipment_invoice_sftp_resource": sftp.Resource(
            host="usftp.sharkninja.com",
            username=dagster.EnvVar("PUROLATOR_SFTP_USER"),
            password=dagster.EnvVar("PUROLATOR_SFTP_PASSWORD"),
        ),
    },
    jobs=[
        _purolator_invoice_job,
    ],
    sensors=[
        purolator_invoice_sensor,
    ],
)
