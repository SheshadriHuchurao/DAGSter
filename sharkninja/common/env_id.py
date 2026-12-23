"""This purpose of this module is to identify the deployment environment.

Attributes:
    environment: The detected deployment environment.
    path: The relative file system path associated with the detected
        deployment environment.
"""

import enum
import getpass
import os
import pathlib
from typing import Final

import dagster


class Environment(enum.StrEnum):
    """A deployment environment."""

    DEV = enum.auto()
    STG = enum.auto()
    PROD = enum.auto()


def _detect_environment() -> Environment:
    env = Environment.DEV
    if os.getenv("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1":
        env = Environment.STG
    elif os.getenv("DAGSTER_CLOUD_DEPLOYMENT_NAME") == Environment.PROD.value:
        env = Environment.PROD
    return env


# pylint: disable=invalid-name
environment: Final = _detect_environment()
# pylint: enable=invalid-name


def _determine_path() -> pathlib.Path:
    the_path = pathlib.Path(environment.value)
    if environment == Environment.DEV:
        user = getpass.getuser()
        the_path = the_path / user
    return the_path


def _determine_default_sensor_status() -> dagster.DefaultSensorStatus:
    status = dagster.DefaultSensorStatus.RUNNING
    if environment == Environment.DEV:
        status = dagster.DefaultSensorStatus.STOPPED
    return status


def _determine_default_schedule_status() -> dagster.DefaultScheduleStatus:
    status = dagster.DefaultScheduleStatus.RUNNING
    if environment == Environment.DEV:
        status = dagster.DefaultScheduleStatus.STOPPED
    return status


# pylint: disable=invalid-name
path: Final = _determine_path()
default_sensor_status: Final = _determine_default_sensor_status()
default_schedule_status: Final = _determine_default_schedule_status()
