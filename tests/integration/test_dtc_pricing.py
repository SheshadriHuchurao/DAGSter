"""In this module are integration tests for the package `dtc_pricing`."""

import datetime
from collections.abc import Mapping
from typing import cast

from dagster_aws import s3

import dagster
from sharkninja import definitions
from sharkninja.dtc_pricing import definitions as dtc_defs
from tests.common import dtc_pricing as dtc_test_utils


def test_promo_sensor() -> None:
    """Tests the sensor `dtc_pricing_promo`."""
    resources = definitions.defs.resources
    assert isinstance(resources, Mapping)
    share_point_res = dtc_test_utils.get_share_point_resource(resources)
    context = dagster.build_sensor_context()
    output = dtc_defs.dtc_pricing_promo(
        context, share_point_resource=share_point_res
    )
    assert isinstance(output, dagster.SkipReason)
    assert output.skip_message is not None
    assert output.skip_message.startswith("No trigger file found")


def test_sr_and_employee_sensor() -> None:
    """Tests the sensor `dtc_pricing_sr_and_employee`."""
    resources = cast(Mapping, definitions.defs.resources)
    # pylint: disable=unsubscriptable-object
    uninitialized = resources["s3_resource"]
    # pylint: enable=unsubscriptable-object
    assert isinstance(uninitialized, s3.S3Resource)
    s3_res = uninitialized.process_config_and_initialize()
    output = dtc_defs.dtc_pricing_sr_and_employee(s3_resource=s3_res)
    assert isinstance(output, dagster.RunRequest)
    # pylint: disable=no-member
    assert output.run_key is not None
    timestamp = datetime.datetime.fromisoformat(output.run_key)
    # pylint: enable=no-member
    assert timestamp > datetime.datetime(
        2026, 1, 19, tzinfo=datetime.timezone.utc
    )
    assert timestamp <= datetime.datetime.now(datetime.timezone.utc)
