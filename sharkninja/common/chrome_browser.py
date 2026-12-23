"""Module to open browser"""

import os
import pathlib
import tempfile
import zipfile
from pathlib import Path

import boto3
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service

from dagster import AssetExecutionContext, ConfigurableResource
from sharkninja.adaptive._constants import DOWNLOAD_DIR


class ChromeBrowserResource(ConfigurableResource):
    """Dagster resource for connecting to Oracle ATP using wallet from S3."""

    aws_access_key: str
    aws_secret: str
    aws_bucket: str

    def get_chrome_driver(
        self, context: AssetExecutionContext
    ) -> pathlib.Path:
        """Get Chrome driver path."""

        s3 = boto3.client(
            "s3",
            aws_access_key_id=self.aws_access_key,
            aws_secret_access_key=self.aws_secret,
        )
        chrome_driver_s3_file = "chrome_driver/chromedriver-linux64.zip"

        if context.log:
            context.log.info(
                f"Download Chrome Driver zip file : {chrome_driver_s3_file}"
            )

        temp_dir = tempfile.mkdtemp()

        if context.log:
            context.log.info(
                f"Temporary directory for Chrome driver: {temp_dir}"
            )

        chrome_driver_zip_file = os.path.join(
            temp_dir, "chromedriver-linux64.zip"
        )

        if context.log:
            context.log.info(f"AWS S3 bucket and file {self.aws_bucket}")

        s3.download_file(
            self.aws_bucket,
            chrome_driver_s3_file,
            chrome_driver_zip_file,
        )

        if context.log:
            context.log.info("Downloaded Chrome Driver zip file from S3")

        with zipfile.ZipFile(chrome_driver_zip_file, "r") as zf:
            zf.extractall(temp_dir)

        full_chrome_driver_path = (
            Path(temp_dir) / "chromedriver-linux64" / "chromedriver"
        )
        full_chrome_driver_path.chmod(0o755)

        context.log.info(f"chrome driver path {full_chrome_driver_path}")
        return full_chrome_driver_path

    def build_chrome(self, context: AssetExecutionContext) -> webdriver.Chrome:
        """Open chrome with set of parameters"""

        chrome_options = Options()
        chrome_options.binary_location = "/usr/bin/google-chrome"
        chrome_options.add_argument("--headless=new")
        chrome_options.add_argument("--no-sandbox")
        chrome_options.add_argument("--disable-dev-shm-usage")
        chrome_options.add_argument("--disable-gpu")
        chrome_options.add_argument("--window-size=1920,1080")

        prefs = {
            "download.default_directory": str(DOWNLOAD_DIR),
            "download.prompt_for_download": False,
            "download.directory_upgrade": True,
            "safebrowsing.enabled": True,
            "profile.default_content_setting_values.automatic_downloads": 1,
        }
        chrome_options.add_experimental_option("prefs", prefs)

        driver = webdriver.Chrome(
            service=Service("/usr/local/bin/chromedriver"),
            options=chrome_options,
        )

        assert os.path.exists(
            "/usr/bin/google-chrome"
        ), "Chrome binary not found!"
        context.log.info(
            f"Chrome binary exists: {os.path.exists('/usr/bin/google-chrome')}"
        )

        assert os.path.exists(
            "/usr/local/bin/chromedriver"
        ), "Chrome driver binary not found!"
        context.log.info(
            f"Chrome driver binary exists: "
            f"{os.path.exists('/usr/local/bin/chromedriver')}"
        )

        return driver
