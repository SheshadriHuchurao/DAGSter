"""Commong module is for Oracle ATP Database connection"""

# resources/oracle_atp_resource.py
import os
import tempfile
import zipfile

import boto3
import oracledb

import sharkninja.common.env_id as env

# import dagster
from dagster import ConfigurableResource, InitResourceContext


class OracleATPResource(ConfigurableResource):
    """Dagster resource for connecting to Oracle ATP using wallet from S3."""

    aws_access_key: str
    aws_secret: str
    aws_bucket: str

    oracle_dsn: str
    oracle_user: str
    oracle_password: str
    oracle_atp_wallet_bucket: str
    oracle_wallet_password: str

    def get_connection(
        self, context: InitResourceContext
    ) -> oracledb.Connection:
        """Download wallet from S3 and return Oracle ATP connection."""

        # Step 1: Download wallet
        s3 = boto3.client(
            "s3",
            aws_access_key_id=self.aws_access_key,
            aws_secret_access_key=self.aws_secret,
        )
        evironment = env.environment.name.upper()
        wallet_file = f"oracle_atp_connection/{evironment}/wallet.zip"

        if context.log:
            context.log.info(f"Download Oracle ATP wallet : {wallet_file}")

        temp_dir = tempfile.mkdtemp()

        if context.log:
            context.log.info(f"Temporary directory for wallet: {temp_dir}")

        wallet_zip = os.path.join(temp_dir, "wallet.zip")

        if context.log:
            context.log.info(f"aws s3 bucket and file {self.aws_bucket}")
        s3.download_file(
            self.oracle_atp_wallet_bucket,
            wallet_file,
            wallet_zip,
        )

        if context.log:
            context.log.info("Downloaded Oracle ATP wallet.zip from S3")

        # Step 2: Extract wallet
        with zipfile.ZipFile(wallet_zip, "r") as zf:
            zf.extractall(temp_dir)

        # Step 3: Connect to Oracle
        connection = oracledb.connect(
            user=self.oracle_user,
            password=self.oracle_password,
            dsn=self.oracle_dsn,
            config_dir=temp_dir,
            wallet_location=temp_dir,
            wallet_password=self.oracle_wallet_password,
        )

        if context.log:
            context.log.info("Connected to Oracle ATP successfully")
        return connection
