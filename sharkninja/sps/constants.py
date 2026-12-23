from dagster import EnvVar

_RETAILERS = [
    "TargetUSA",
    "DicksSportingGoods",
    "LowesVendorPlusPortal",
    "CostcoPortal",
    "TargetUSADaily",
    "HomeDepotPortal",
    "CostcoCanada",
]
_SFTP_FOLDER = "out/retailerfiles"
_SNOWFLAKE_DATABASE = EnvVar("SNOWFLAKE_DATABASE").get_value()
_BUCKET = EnvVar("DAGSTER_AWS_BUCKET").get_value()
