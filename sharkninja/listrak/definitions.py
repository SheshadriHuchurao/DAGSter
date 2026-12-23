from dagster import (
    Definitions,
    EnvVar,
    load_assets_from_modules,
    load_assets_from_package_module,
)
from sharkninja.common import sftp

from . import assets as project_assets
from . import constants
from .assets import email_sms

email_sms_assets = load_assets_from_modules([email_sms])

all_assets = load_assets_from_package_module(
    project_assets, group_name=constants.GROUP_NAME
)

defs = Definitions(
    assets=[*email_sms_assets],
    jobs=[
        email_sms.listrak_email_sms_sftp_to_s3,
    ],
    schedules=[
        email_sms.listrak_email_sms_sftp_to_s3_schedule,
    ],
    resources={
        "listrak_email_sms_sftp": sftp.Resource(
            host=EnvVar("LISTRAK_EMAIL_SMS_HOST"),
            username=EnvVar("LISTRAK_EMAIL_SMS_USER"),
            password=EnvVar("LISTRAK_EMAIL_SMS_PWD"),
        )
    },
)
