"""Tiny resource that supplies the Adaptive sheet name as a simple string."""

import os

# import pathlib
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Literal, Optional

import boto3
import pendulum as pdl
from selenium import webdriver
from selenium.common.exceptions import StaleElementReferenceException
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

import dagster
from sharkninja.adaptive import _constants as adaptive_const
from sharkninja.common.chrome_browser import ChromeBrowserResource

USERNAME = os.getenv("ADAPTIVE_USERNAME")
PASSWORD = os.getenv("ADAPTIVE_PASSWORD")
ADAPTIVE_URL = os.getenv("ADAPTIVE_URL")


AdaptiveStep = Literal["login", "open_report", "set_filters", "run_download"]


@dataclass(frozen=True)
class AdaptiveReportRequest:
    """Parameters needed to run an Adaptive report."""

    report_name: str
    level_value: str
    version_1: str
    version_2: str


def run_adaptive_report(
    req_report: AdaptiveReportRequest,
    context: dagster.AssetExecutionContext,
    chrome_driver: ChromeBrowserResource,
    stop_after: Optional[AdaptiveStep] = None,
) -> Optional[Path]:
    """
    Runs Adaptive flow with param-driven report_name / level / versions.
    """
    adaptive_url, username, password = _ensure_env()
    driver = None
    try:

        driver = chrome_driver.build_chrome(context)
        wait = WebDriverWait(driver, 90)

        # STEP 1: login
        context.log.info("[STEP 1/4] Login")
        _login_to_adaptive(driver, wait, adaptive_url, username, password)
        if stop_after == "login":
            return None

        # STEP 2: open Shared reports and click report
        context.log.info("[STEP 2/4] Navigate → Reports → Shared")
        _navigate_to_shared_reports(driver, wait, chrome_driver, context)

        context.log.info(f"[STEP 2/4] Click report: {req_report.report_name}")
        report_xpath = (
            "//table//button[@data-automation-id='Button' "
            f"and normalize-space(text())='{req_report.report_name}']"
        )
        report_link = WebDriverWait(driver, 30).until(
            EC.presence_of_element_located((By.XPATH, report_xpath))
        )
        driver.execute_script(
            "arguments[0].scrollIntoView({block: 'center'});", report_link
        )
        time.sleep(10)
        driver.execute_script("arguments[0].click();", report_link)
        context.log.info("[STEP 2/4] Report clicked")
        time.sleep(60)

        _capture_debug_page_to_s3(
            driver, context, chrome_driver, label="after_reports_click"
        )
        if stop_after == "open_report":
            return None

        context.log.info("[STEP 3/4] Set Version 1")
        select_version_combo(
            driver,
            wait,
            req_report.version_1,
            "CY24 7+5 Forecast (Aug)",
            context,
        )
        time.sleep(5)

        context.log.info("[STEP 3/4] Set Version 2")
        select_version_combo(
            driver,
            wait,
            req_report.version_2,
            "CY24 8+4 Forecast (Sep)",
            context,
        )
        time.sleep(5)

        if stop_after == "set_filters":
            return None

        # STEP 4: run + download
        context.log.info("[STEP 4/4] Click Run Report and download")
        click_run_report(driver, wait, chrome_driver, context)

        downloaded = download_report_file(
            adaptive_const.DOWNLOAD_DIR, context, timeout=300
        )
        context.log.info(f"[STEP 4/4] Downloaded file: {downloaded}")
        return downloaded

    except Exception as exc:
        context.log.exception("Error during Adaptive report run", exc_info=exc)
        raise
    finally:
        time.sleep(2)
        if driver is not None:
            driver.quit()


def delete_existing_report_file():
    """delete existing file before starting process"""

    expected_filename = "Adj__OpEx_Comparison_Retrieve_(By_Month_&_Geo).xlsx"
    download_file_path = Path(adaptive_const.DOWNLOAD_DIR) / expected_filename

    if download_file_path.exists():
        print(f"Removing existing file: {download_file_path}")
        try:
            os.remove(download_file_path)
        except Exception as e:  # pylint: disable=broad-exception-caught
            print(f"Could not delete {download_file_path}: {e}")


def previous_month_forecast_value(dt: datetime) -> str:
    """Get version value for comparison report for previous month."""
    pdt = pdl.instance(dt).in_timezone("US/Eastern")
    prev = pdt.add(months=-1)
    if pdt.day < 15:
        prev = pdt.add(months=-2)
    return f"{prev.year} {prev.format('MMMM')} Forecast"


def current_month_forecast_value(dt: datetime) -> str:
    """Get version value for comparison report for current month."""
    pdt = pdl.instance(dt).in_timezone("US/Eastern")
    curr = pdt.add(months=0)
    if pdt.day < 15:
        curr = pdt.add(months=-1)
    return f"{curr.year} {curr.format('MMMM')} Forecast"


def _ensure_env() -> tuple[str, str, str]:
    """Return required Adaptive credentials, or raise if not configured."""
    if ADAPTIVE_URL is None or USERNAME is None or PASSWORD is None:
        raise RuntimeError(
            "Environment variables ADAPTIVE_URL, ADAPTIVE_USERNAME, "
            "ADAPTIVE_PASSWORD must be set"
        )
    return ADAPTIVE_URL, USERNAME, PASSWORD


def _login_to_adaptive(
    driver: webdriver.Chrome,
    wait: WebDriverWait,
    adaptive_url: str,
    username: str,
    password: str,
) -> None:
    """Log into Adaptive using the provided credentials."""
    driver.get(adaptive_url)

    wait.until(EC.visibility_of_element_located((By.ID, "inputEmail")))

    username_field = driver.find_element(By.ID, "inputEmail")
    username_field.clear()
    username_field.send_keys(username)

    password_field = driver.find_element(By.ID, "inputPassword")
    password_field.clear()
    password_field.send_keys(password)

    sign_in_button = driver.find_element(By.ID, "submit")
    sign_in_button.click()
    print("Login successful!")


def _navigate_to_shared_reports(
    driver: webdriver.Chrome,
    wait: WebDriverWait,
    chrome_driver: ChromeBrowserResource,
    context: dagster.AssetExecutionContext,
) -> None:
    """Open the hamburger menu, go to Reports → Shared."""
    time.sleep(5)
    context.log.info("Clicked on hamburger menu.")
    hamburger = wait.until(
        EC.element_to_be_clickable(
            (
                By.XPATH,
                "//button[contains(@class, "
                "'sc-KXCwU bVnqHe sc-fUxXra entcdk sc-iapoih hjbIjG') "
                " or contains(@aria-label, 'Global Navigation')]",
            )
        )
    )

    hamburger.click()
    time.sleep(5)
    context.log.info("Clicked on Reports menu.")
    report_link = wait.until(
        EC.element_to_be_clickable(
            (By.XPATH, "//a[contains(@href, '/reports')]")
        )
    )

    report_link.click()
    context.log.info("Report menu clicked")

    time.sleep(20)
    context.log.info("Clicked on Shared menu.")

    _capture_debug_page_to_s3(
        driver, context, chrome_driver, label="after_reports_nav"
    )

    shared_link = wait.until(
        EC.element_to_be_clickable(
            (
                By.XPATH,
                "//button[contains(@class, 'sc-dDMWDj sc-hNLEiv fsRPsg rpidy') "
                " or contains(@aria-label, 'Shared')]",
            )
        )
    )
    shared_link.click()

    time.sleep(30)
    context.log.info("Shared report page opened.")
    _capture_debug_page_to_s3(
        driver, context, chrome_driver, label="after_shared_nav"
    )


def check_for_latest_file(
    path: Path,
    context: Optional[dagster.AssetExecutionContext] = None,
) -> Optional[Path]:
    """function searches for most recent file"""
    if context is not None:
        context.log.info("selecting latest file")

    files = [p for p in path.glob("*") if p.is_file()]
    return max(files, key=lambda p: p.stat().st_mtime) if files else None


# pylint: disable=inconsistent-return-statements


def download_report_file(
    download_dir: Path,
    context: Optional[dagster.AssetExecutionContext] = None,
    timeout: int = 300,
) -> Path:
    """
    Waits until a new file appears and any .crdownload temp file is gone.
    Returns the final downloaded file Path.
    """
    start = time.time()

    if context is not None:
        context.log.info(
            f"Searching for latest downloaded file at path {download_dir}"
        )

    baseline = check_for_latest_file(download_dir, context)
    baseline_mtime = baseline.stat().st_mtime if baseline else 0
    downloaded_file: Optional[Path] = None

    if context is not None:
        context.log.info("Picked latest downloaded file.")

    while True:
        if context is not None:
            file_names: list[str] = [
                p.name for p in download_dir.glob("*") if p.is_file()
            ]
            context.log.info(
                f"Checking download dir {download_dir}, files: {file_names}"
            )

        # For logic: paths are List[Path]
        file_paths: list[Path] = [
            p for p in download_dir.glob("*") if p.is_file()
        ]

        finished: list[Path] = [
            p
            for p in file_paths
            if p.suffix != ".crdownload" and p.stat().st_mtime > baseline_mtime
        ]

        if finished:
            downloaded_file = max(finished, key=lambda p: p.stat().st_mtime)
            temp = downloaded_file.with_suffix(
                downloaded_file.suffix + ".crdownload"
            )

            if context is not None:
                context.log.info("Report File download completed.")

            if not temp.exists():
                return downloaded_file

        if time.time() - start > timeout:
            if context is not None:
                context.log.info(
                    "Timed out waiting for file download to complete."
                )
            raise TimeoutError(
                "Timed out waiting for file download to complete."
            )

        time.sleep(1)


def click_run_report(
    driver: webdriver.Chrome,
    wait: WebDriverWait,
    chrome_driver: ChromeBrowserResource,
    context: dagster.AssetExecutionContext,
):
    """
    Clicks the 'Run Report' button in Adaptive.
    Uses two robust locators: by exact text and by data-automation-id + text.
    """
    try:
        context.log.info("Clicking on 'Run Report button to download report.")
        run_btn = wait.until(
            EC.element_to_be_clickable(
                (By.XPATH, "//button[normalize-space()='Run Report']")
            )
        )
        context.log.info("Run Report button to clicked.")

        time.sleep(15)
        _capture_debug_page_to_s3(
            driver, context, chrome_driver, "download_report"
        )
    except Exception:  # pylint: disable=broad-exception-caught
        context.log.info("Fall back option to search for Run Report button.")
        run_btn = wait.until(
            EC.element_to_be_clickable(
                (
                    By.XPATH,
                    "//button[@data-automation-id='Button' and normalize-space()='Run Report']",
                )
            )
        )

    context.log.info("Run Report button to clicked.")
    run_btn.click()


def select_version_combo(
    driver: webdriver.Chrome,
    wait: WebDriverWait,
    option_text: str,
    combo_label: str,
    context: dagster.AssetExecutionContext,
):
    """Select a specific option from a combo box identified by its label text."""

    context.log.info(f"Selecting '{option_text}' under class '{combo_label}'")
    version_combo_button = wait.until(
        EC.element_to_be_clickable(
            (
                By.XPATH,
                f"//button[@role='combobox' and @data-automation-id='Button' "
                f"and contains(normalize-space(.), '{combo_label}')]",
            )
        )
    )

    version_combo_button.click()
    context.log.info(f"{combo_label} combo clicked")

    context.log.info(f"Search for value {option_text} in version combo")
    search_box = wait.until(
        EC.element_to_be_clickable(
            (By.XPATH, "//input[@aria-label='Search' and @type='search']")
        )
    )

    # Clear any existing value
    search_box.clear()

    # Type your text
    search_box.send_keys(option_text)

    context.log.info(f"Value {option_text} searched in version combo")
    search_box.send_keys(Keys.ENTER)

    context.log.info(f"Select Value {option_text} from version combo")
    max_retries = 3
    for attempt in range(max_retries):
        try:
            row = wait.until(
                EC.element_to_be_clickable(
                    (
                        By.XPATH,
                        f"//div[normalize-space(text())='{option_text}']",
                    )
                )
            )
            driver.execute_script(
                "arguments[0].scrollIntoView({block: 'center'});", row
            )
            driver.execute_script("arguments[0].click();", row)
            break
        except StaleElementReferenceException:
            if attempt == max_retries - 1:
                raise
            context.log.warning(
                f"StaleElementReferenceException on attempt {attempt + 1}, retrying..."
            )
    context.log.info(f"Value {option_text} selected in version combo.")


def select_level_combo(
    wait: WebDriverWait,
    option_text: str,
    label_text: str,
    context: dagster.AssetExecutionContext,
):
    """Select a specific option from a combo box identified by its label text."""
    context.log.info(f"Selecting '{option_text}' in combo '{label_text}'")

    level_combo_xpath = (
        "//div[@data-automation-id='ToolbarItem']"
        "//button[@data-automation-id='Button' and @type='button'"
        " and contains(@class, 'sc-gNmOuq')]"
    )

    level_combo_button = wait.until(
        EC.element_to_be_clickable((By.XPATH, level_combo_xpath))
    )
    level_combo_button.click()
    context.log.info(f"{label_text} combo clicked")

    wait.until(
        EC.presence_of_element_located(
            (By.XPATH, "//table | //tr[@role='row']")
        )
    )
    context.log.info("Level row expanded to select value.")
    data_row = wait.until(
        EC.element_to_be_clickable(
            (By.XPATH, f"//tr[.//div[text()='{option_text}']]")
        )
    )
    data_row.click()
    context.log.info("Level row selected.")


def _capture_debug_page_to_s3(
    driver: webdriver.Chrome,
    context: dagster.AssetExecutionContext,
    chrome_driver: ChromeBrowserResource,
    label: str,
) -> None:
    """
    Capture a screenshot and HTML of the current page and upload them to S3
    using the AWS credentials/bucket defined on ChromeBrowserResource.
    """
    try:
        ts = int(time.time())
        tmp_dir = Path("/tmp")
        tmp_dir.mkdir(parents=True, exist_ok=True)

        # Local file paths
        screenshot_path = tmp_dir / f"adaptive_{label}_{ts}.png"
        html_path = tmp_dir / f"adaptive_{label}_{ts}.html"

        driver.save_screenshot(str(screenshot_path))

        with open(html_path, "w", encoding="utf-8") as f:
            f.write(driver.page_source)

        context.log.info(f"Saved debug screenshot to {screenshot_path}")
        context.log.info(f"Saved debug HTML to {html_path}")

        s3 = boto3.client(
            "s3",
            aws_access_key_id=chrome_driver.aws_access_key,
            aws_secret_access_key=chrome_driver.aws_secret,
        )
        bucket = chrome_driver.aws_bucket

        base_key = f"adaptive/debug/{label}/{ts}"
        screenshot_key = f"{base_key}.png"
        html_key = f"{base_key}.html"

        s3.upload_file(str(screenshot_path), bucket, screenshot_key)
        context.log.info(
            f"Uploaded screenshot to s3://{bucket}/{screenshot_key}"
        )

        s3.upload_file(str(html_path), bucket, html_key)
        context.log.info(f"Uploaded HTML to s3://{bucket}/{html_key}")

    except Exception as exc:  # pylint: disable=broad-exception-caught
        context.log.warning(
            f"Failed to capture/upload debug page for label '{label}': {exc}"
        )
