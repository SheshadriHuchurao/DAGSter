"""In this module are tests for the module `utils`."""

import datetime
import gzip
import importlib
import io
import logging
import os
import pathlib
from collections.abc import Iterator
from types import ModuleType
from typing import Final
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.common import constants, division, env_id, utils

_DEPLOYMENT_VARIABLE_NAME: Final = "DAGSTER_CLOUD_DEPLOYMENT_NAME"


def test_skip_reason_if_job_running_returns_skip_when_active() -> None:
    """A ``SkipReason`` is returned when a non-terminal run of the job exists."""
    context = mock.Mock()
    context.instance.get_runs.return_value = ["active-run"]
    result = utils.skip_reason_if_job_running(context, "some_job")
    assert isinstance(result, dagster.SkipReason)


def test_skip_reason_if_job_running_returns_none_when_idle() -> None:
    """``None`` is returned and the run filter targets non-terminal statuses."""
    context = mock.Mock()
    context.instance.get_runs.return_value = []
    result = utils.skip_reason_if_job_running(context, "some_job")
    assert result is None
    runs_filter = context.instance.get_runs.call_args.kwargs["filters"]
    assert runs_filter.job_name == "some_job"
    assert dagster.DagsterRunStatus.STARTED in runs_filter.statuses


def test_skip_reason_if_job_running_covers_every_non_terminal_status() -> None:
    """Any run that has not finished blocks the next tick, ``MANAGED`` too.

    Derived from Dagster's own enum minus its three terminal statuses, so a
    status Dagster adds later is not silently treated as idle.
    """
    context = mock.Mock()
    context.instance.get_runs.return_value = []
    utils.skip_reason_if_job_running(context, "some_job")
    runs_filter = context.instance.get_runs.call_args.kwargs["filters"]
    terminal = {
        dagster.DagsterRunStatus.SUCCESS,
        dagster.DagsterRunStatus.FAILURE,
        dagster.DagsterRunStatus.CANCELED,
    }
    assert (
        set(runs_filter.statuses) == set(dagster.DagsterRunStatus) - terminal
    )


def test_upload_to_s3() -> None:
    """Tests the function `upload_to_s3`."""
    s3_resource = mock.Mock()
    domain_name = division.DomainName("a_domain")
    a_data_set_def = division.PartitionedDataSetDef(domain_name, "a_data_set")
    partition_def = division.DailyPartitionDef(
        data_set_def=a_data_set_def,
        date=datetime.date(2024, 10, 1),
    )
    file_like_object = io.BytesIO()
    utils.upload_to_s3(s3_resource, partition_def, file_like_object)
    s3_resource.get_client.assert_called_once_with()
    s3_resource.get_client.return_value.upload_fileobj.assert_called_once()
    args = s3_resource.get_client.return_value.upload_fileobj.call_args[0]
    assert args[0] == file_like_object
    assert args[1] == constants.BUCKET
    assert args[2].endswith("a-domain/a-data-set/2024/10/01.csv.gz")


def test_upload_file_to_s3() -> None:
    """Tests the function `upload_file_to_s3`."""
    s3_resource = mock.Mock()
    domain_name = division.DomainName("b_domain")
    data_set_def = division.UnpartitionedDataSetDef(domain_name, "b_data_set")
    file_path = pathlib.Path("a/local/file/path")
    utils.upload_file_to_s3(s3_resource, data_set_def, file_path)
    s3_resource.get_client.assert_called_once_with()
    s3_resource.get_client.return_value.upload_file.assert_called_once_with(
        str(file_path),
        constants.BUCKET,
        str(data_set_def.path),
    )


def test_gzip_file(tmp_path: pathlib.Path) -> None:
    """Tests the function `gzip_file`."""
    file_path = tmp_path / "sample.txt"
    file_path.write_text("hello")
    gzipped = utils.gzip_file(file_path)
    assert gzipped == file_path.with_suffix(".txt.gz")
    with gzip.open(gzipped, "rt") as f_in:
        contents = f_in.read()
    assert contents == "hello"


def test_gzip_file_deterministically_writes_the_same_bytes(
    tmp_path: pathlib.Path,
) -> None:
    """Identical contents compress to identical bytes.

    Snowflake's `COPY` load history keys on the S3 object's ETag, so a
    partition re-uploaded from unchanged input loads its rows a second time
    unless the compressed bytes match. Two files of the same contents in
    different directories cover both fields `gzip.open` varies: the MTIME
    stamp and the stored source file name.
    """
    first = tmp_path / "first" / "sample.txt"
    second = tmp_path / "second" / "other_name.txt"
    for path in (first, second):
        path.parent.mkdir()
        path.write_text("hello")

    first_bytes = utils.gzip_file_deterministically(first).read_bytes()
    second_bytes = utils.gzip_file_deterministically(second).read_bytes()

    assert first_bytes == second_bytes
    # Bytes 4-7 are the header's MTIME field, and bit 3 of the flag byte is
    # `FNAME`. Asserted directly so that a regression names the cause rather
    # than only reporting that two byte strings differ.
    assert first_bytes[4:8] == b"\x00\x00\x00\x00"
    assert not first_bytes[3] & 0x08


def test_to_snake_case() -> None:
    """Tests the function `to_snake_case`."""
    assert utils.to_snake_case("CHINA_BPA_REPORT") == "china_bpa_report"
    assert (
        utils.to_snake_case("NewHorizonCustomers") == "new_horizon_customers"
    )
    assert (
        utils.to_snake_case("NewHorizonCustOpenOrderShipmentWK")
        == "new_horizon_cust_open_order_shipment_wk"
    )
    assert (
        utils.to_snake_case("NewHorizonOpenPRandUnissuedPO")
        == "new_horizon_open_pr_and_unissued_po"
    )
    assert (
        utils.to_snake_case("NewHorizon_Monthly_Consensus")
        == "new_horizon_monthly_consensus"
    )
    assert (
        utils.to_snake_case("aged90PlusDaysSellableInventoryUnits")
        == "aged_90_plus_days_sellable_inventory_units"
    )
    assert utils.to_snake_case("year1776") == "year_1776"
    assert utils.to_snake_case("United Kingdom") == "united_kingdom"
    assert utils.to_snake_case("Canada DIL") == "canada_dil"


def test_define_prefixed_asset_job() -> None:
    """Tests the function `define_asset_job`."""

    @dagster.asset
    def an_asset() -> None:
        pass

    domain_name = division.DomainName("foo")
    job = utils.define_asset_job(domain_name, "bar", [an_asset])
    assert job.name == "foo_bar"
    assert job.tags
    assert job.tags["domain"] == "foo"

    tagged_job = utils.define_asset_job(
        domain_name,
        "baz",
        dagster.AssetSelection.keys("an_asset"),
        extra_tags={"foo/shop": "us_store", "domain": "ignored"},
    )
    assert tagged_job.name == "foo_baz"
    assert tagged_job.tags
    assert tagged_job.tags["domain"] == "foo"
    assert tagged_job.tags["foo/shop"] == "us_store"


def test_rename_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests the function `rename_env_vars`"""
    monkeypatch.setenv("CI", "some_value")
    test_mapping = {"TEST_1": "CI"}
    utils.rename_env_vars(env_var_mapping=test_mapping)

    assert os.environ["TEST_1"] == os.getenv("CI")


def test_rename_env_vars_not_present():
    """Tests the function `rename_env_vars` when missing from env"""
    test_mapping = {"TEST_1": "NOT_HERE"}

    with pytest.raises(KeyError):
        utils.rename_env_vars(env_var_mapping=test_mapping)


@pytest.fixture(name="deployed_constants")
def _deployed_constants(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[ModuleType]:
    """Yields the module `constants` as it is in a deployed environment."""
    original_deployment_name = os.getenv(_DEPLOYMENT_VARIABLE_NAME)
    monkeypatch.setenv(_DEPLOYMENT_VARIABLE_NAME, "prod")
    importlib.reload(env_id)
    yield importlib.reload(constants)
    if original_deployment_name is None:
        monkeypatch.delenv(_DEPLOYMENT_VARIABLE_NAME)
    else:
        monkeypatch.setenv(_DEPLOYMENT_VARIABLE_NAME, original_deployment_name)
    importlib.reload(env_id)
    importlib.reload(constants)


def test_dlt_env_var_mapping_only_references_deployed_env_vars(
    monkeypatch: pytest.MonkeyPatch,
    deployed_constants: ModuleType,
) -> None:
    """`DLT_ENV_VAR_MAPPING` must only reference env vars present in deployment.

    Regression test for PR #599, which added a mapping whose value was
    `SNOWFLAKE_PRIVATE_KEY_PATH` — an env var not set in the deployed
    environment — causing every asset that calls `rename_env_vars` with
    this mapping (e.g. `unis_assets`) to raise `KeyError` at runtime.
    The mapping keys are the DLT env var names populated by
    `rename_env_vars`.
    """
    deployed_snowflake_env_vars = {
        "SNOWFLAKE_DATABASE": "db",
        "SNOWFLAKE_USER": "user",
        "SNOWFLAKE_ACCOUNT": "acct",
        "SNOWFLAKE_WAREHOUSE": "wh",
        "SNOWFLAKE_PRIVATE_KEY": "key",
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE": "passphrase",
    }
    for value in deployed_constants.DLT_ENV_VAR_MAPPING.values():
        if value not in deployed_snowflake_env_vars:
            monkeypatch.delenv(value, raising=False)
    for key, value in deployed_snowflake_env_vars.items():
        monkeypatch.setenv(key, value)

    utils.rename_env_vars(
        env_var_mapping=deployed_constants.DLT_ENV_VAR_MAPPING
    )


def test_dlt_env_var_mapping_uses_a_key_pair_in_dev() -> None:
    """In the dev environment dlt reads the private key from a local file."""
    assert (
        f"{constants.DLT_PREFIX}PASSWORD" not in constants.DLT_ENV_VAR_MAPPING
    )
    assert (
        constants.DLT_ENV_VAR_MAPPING[
            f"{constants.DLT_PREFIX}PRIVATE_KEY_PATH"
        ]
        == "SNOWFLAKE_PRIVATE_KEY_PATH"
    )


def test_dlt_env_var_mapping_uses_a_key_pair_when_deployed(
    deployed_constants: ModuleType,
) -> None:
    """In a deployed environment dlt reads the private key's value."""
    assert (
        f"{constants.DLT_PREFIX}PASSWORD"
        not in deployed_constants.DLT_ENV_VAR_MAPPING
    )
    assert (
        deployed_constants.DLT_ENV_VAR_MAPPING[
            f"{constants.DLT_PREFIX}PRIVATE_KEY"
        ]
        == "SNOWFLAKE_PRIVATE_KEY"
    )
    assert (
        deployed_constants.DLT_ENV_VAR_MAPPING[
            f"{constants.DLT_PREFIX}PRIVATE_KEY_PASSPHRASE"
        ]
        == "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"
    )


def test_download_file_from_sftp_downloads_one_file(
    tmp_path: pathlib.Path,
) -> None:
    """Tests the function `download_file_from_sftp`.

    It delegates to `download_files_from_sftp`, so a single-file caller also
    gets the connection closed afterwards.
    """
    context = dagster.build_asset_context()
    sftp_client = mock.Mock()
    sftp_resource = mock.Mock()
    sftp_resource.get_client.return_value = sftp_client
    download_dir = tmp_path / "downloads"

    with mock.patch("sharkninja.common.utils.sftp.close_client") as mock_close:
        result = utils.download_file_from_sftp(
            context,
            pathlib.Path("/remote/a.xlsx"),
            sftp_resource,
            download_dir,
        )

    assert result == download_dir / "a.xlsx"
    sftp_client.get.assert_called_once()
    assert sftp_client.get.call_args.args[0] == "/remote/a.xlsx"
    mock_close.assert_called_once_with(context.log, sftp_client)


def test_download_files_from_sftp_uses_one_connection(
    tmp_path: pathlib.Path,
) -> None:
    """Tests the function `download_files_from_sftp`.

    One connection for the whole batch is the point: a fresh
    `paramiko.Transport` per file costs an SSH handshake each (roughly four
    seconds against `caftp`) and leaks a thread and a socket, which a
    dozens-of-files caller cannot absorb.
    """
    context = dagster.build_asset_context()
    sftp_client = mock.Mock()
    sftp_resource = mock.Mock()
    sftp_resource.get_client.return_value = sftp_client
    download_dir = tmp_path / "downloads"

    with mock.patch("sharkninja.common.utils.sftp.close_client") as mock_close:
        result = utils.download_files_from_sftp(
            context,
            [pathlib.Path("/remote/a.xlsx"), pathlib.Path("/remote/b.xlsx")],
            sftp_resource,
            download_dir,
        )

    sftp_resource.get_client.assert_called_once_with()
    mock_close.assert_called_once_with(context.log, sftp_client)
    assert result == [download_dir / "a.xlsx", download_dir / "b.xlsx"]
    assert [call.args[0] for call in sftp_client.get.call_args_list] == [
        "/remote/a.xlsx",
        "/remote/b.xlsx",
    ]
    assert download_dir.is_dir()


def test_download_files_from_sftp_closes_the_client_on_failure(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a failed download still closes the connection."""
    context = dagster.build_asset_context()
    sftp_client = mock.Mock()
    sftp_client.get.side_effect = OSError("boom")
    sftp_resource = mock.Mock()
    sftp_resource.get_client.return_value = sftp_client

    with mock.patch(
        "sharkninja.common.utils.sftp.close_client"
    ) as mock_close, pytest.raises(OSError):
        utils.download_files_from_sftp(
            context,
            [pathlib.Path("/remote/a.xlsx")],
            sftp_resource,
            tmp_path / "downloads",
        )

    mock_close.assert_called_once_with(context.log, sftp_client)


def _write_workbook(
    file_path: pathlib.Path, sheets: dict[str, pd.DataFrame]
) -> pathlib.Path:
    """Writes a workbook with the given sheets and returns its path."""
    with pd.ExcelWriter(file_path) as writer:
        for sheet_name, frame in sheets.items():
            frame.to_excel(writer, sheet_name=sheet_name, index=False)
    return file_path


def test_read_excel_sheets_concatenates_the_named_sheet(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that each workbook's named sheet is read and concatenated."""
    first = _write_workbook(
        tmp_path / "first.xlsx",
        {"CC Report": pd.DataFrame({"WMS Item": ["a", "b"]})},
    )
    second = _write_workbook(
        tmp_path / "second.xlsx",
        {"CC Report": pd.DataFrame({"WMS Item": ["c"]})},
    )

    frame = utils.read_excel_sheets(
        logging.getLogger("test"), [first, second], "CC Report"
    )

    assert list(frame.columns) == ["wms_item", "_raw_filename", "_row_number"]
    assert list(frame["wms_item"]) == ["a", "b", "c"]
    assert list(frame["_raw_filename"]) == [
        "first.xlsx",
        "first.xlsx",
        "second.xlsx",
    ]
    # Row numbers restart per workbook, so they identify a row within its
    # own file rather than within the concatenation.
    assert list(frame["_row_number"]) == [0, 1, 0]


def test_read_excel_sheets_skips_a_workbook_without_the_sheet(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a workbook lacking the sheet is skipped, not an error.

    Requiring the sheet is what separates the conforming workbooks in a
    watched folder from legacy ones in an unrelated layout.
    """
    conforming = _write_workbook(
        tmp_path / "conforming.xlsx",
        {"CC Report": pd.DataFrame({"WMS Item": ["a"]})},
    )
    legacy = _write_workbook(
        tmp_path / "legacy.xlsx",
        {"Sheet1": pd.DataFrame({"Something Else": ["x"]})},
    )

    frame = utils.read_excel_sheets(
        logging.getLogger("test"), [conforming, legacy], "CC Report"
    )

    assert list(frame["_raw_filename"]) == ["conforming.xlsx"]
    assert "something_else" not in frame.columns


def test_read_excel_sheets_skips_a_file_that_is_not_really_xlsx(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a non-xlsx file carrying the extension is skipped, loudly.

    A 3PL-owned folder can receive an `.xls` or an HTML export named
    `.xlsx`, and one such file must not stop every other workbook in the
    folder from loading - the more so where nothing may delete it. The check
    is structural, so it stays distinguishable from a real xlsx with one
    malformed cell, which must still raise.
    """
    conforming = _write_workbook(
        tmp_path / "conforming.xlsx",
        {"CC Report": pd.DataFrame({"WMS Item": ["a"]})},
    )
    impostor = tmp_path / "impostor.xlsx"
    impostor.write_text("<html><body>not a workbook</body></html>")
    logger = mock.Mock()

    frame = utils.read_excel_sheets(
        logger, [conforming, impostor], "CC Report"
    )

    assert list(frame["_raw_filename"]) == ["conforming.xlsx"]
    logger.error.assert_called_once()


def test_read_excel_sheets_returns_an_empty_frame_when_no_sheet_matches(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that no matching sheet yields an empty frame, not an error.

    The caller decides what that means; a full-reload loader treats it as a
    failure, because the sheet having been renamed is otherwise invisible.
    """
    legacy = _write_workbook(
        tmp_path / "legacy.xlsx",
        {"Sheet1": pd.DataFrame({"Something Else": ["x"]})},
    )

    frame = utils.read_excel_sheets(
        logging.getLogger("test"), [legacy], "CC Report"
    )

    assert frame.empty


def test_read_excel_sheets_reads_every_cell_as_text(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that numbers and dates are read as text, not coerced.

    Inferring dtypes turns a whole-number column with one blank cell into
    `float64`, writing `12.0` where the workbook says `12`, and a date
    column into `Timestamp`. Both would then be typed by the destination
    rather than by the model that knows what the values mean.
    """
    workbook = _write_workbook(
        tmp_path / "typed.xlsx",
        {
            "CC Report": pd.DataFrame(
                {
                    "Quantity Counted": [12, None],
                    "Counted Date": [
                        datetime.datetime(2026, 8, 19),
                        datetime.datetime(2026, 8, 20),
                    ],
                }
            )
        },
    )

    frame = utils.read_excel_sheets(
        logging.getLogger("test"), [workbook], "CC Report"
    )

    assert frame["quantity_counted"].tolist()[0] == "12"
    assert pd.isna(frame["quantity_counted"].tolist()[1])
    assert frame["counted_date"].tolist() == [
        "2026-08-19 00:00:00",
        "2026-08-20 00:00:00",
    ]


def test_read_excel_sheets_aligns_differing_columns_and_warns(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a differing column set aligns by name and is logged.

    Concatenating positionally would shift every later column along; a
    warning is how a schema change in the feed becomes visible.
    """
    first = _write_workbook(
        tmp_path / "first.xlsx",
        {"CC Report": pd.DataFrame({"WMS Item": ["a"], "Velocity": ["A"]})},
    )
    second = _write_workbook(
        tmp_path / "second.xlsx",
        {"CC Report": pd.DataFrame({"WMS Item": ["b"]})},
    )
    logger = mock.Mock()

    frame = utils.read_excel_sheets(logger, [first, second], "CC Report")

    assert list(frame["wms_item"]) == ["a", "b"]
    velocities = frame["velocity"].tolist()
    assert velocities[0] == "A"
    assert pd.isna(velocities[1])
    logger.warning.assert_called_once()


def test_read_excel_sheets_honours_the_header_line(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that `header_line` selects which row holds the column names."""
    workbook = _write_workbook(
        tmp_path / "offset.xlsx",
        {"CC Report": pd.DataFrame({"junk": ["WMS Item", "a"]})},
    )

    frame = utils.read_excel_sheets(
        logging.getLogger("test"), [workbook], "CC Report", header_line=1
    )

    assert list(frame["wms_item"]) == ["a"]


def test_read_excel_sheets_raises_on_columns_that_snake_case_alike(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that two columns snake casing to one name is an error.

    Left alone, the CSV would carry a duplicate header, whatever loads it
    would map the destination column to whichever came first, and the other
    column's values would vanish without a word.
    """
    workbook = _write_workbook(
        tmp_path / "ambiguous.xlsx",
        {"CC Report": pd.DataFrame({"WMS Item": ["a"], "wms  item": ["b"]})},
    )

    with pytest.raises(ValueError, match="duplicate names"):
        utils.read_excel_sheets(
            logging.getLogger("test"), [workbook], "CC Report"
        )


def test_write_data_frame_to_csv(tmp_path: pathlib.Path) -> None:
    """Tests the function `write_data_frame_to_csv`.

    The dialect must be the one `Client.copy_file_into_table` loads: one
    header row, every present value quoted, and a missing value left as a
    bare empty field, which is the only form Snowflake reads as NULL
    (`EMPTY_FIELD_AS_NULL` does not apply to a quoted `""`).
    """
    frame = pd.DataFrame(
        {"a": ["plain", "has,comma", None], "b": ["1", None, "3"]}
    )
    file_path = tmp_path / "nested" / "out.csv"

    result = utils.write_data_frame_to_csv(frame, file_path)

    assert result == file_path
    assert file_path.read_text() == (
        '"a","b"\n' '"plain","1"\n' '"has,comma",\n' ',"3"\n'
    )


def test_write_data_frame_to_csv_quotes_a_trailing_backslash(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a value ending in a backslash is quoted.

    Snowflake's CSV default is `ESCAPE_UNENCLOSED_FIELD = '\\'` and
    `Client._assemble_copy_into` does not override it, so in an unenclosed
    field a trailing backslash escapes the following comma. Verified against
    Snowflake: unquoted, the row `ends\\,b` loads as the single value
    `ends,b` with the next column NULL and every later column of that row
    shifted along - and the `COPY` raises nothing, because it selects
    positionally.
    """
    frame = pd.DataFrame({"a": ["ends\\"], "b": ["b"]})
    file_path = tmp_path / "backslash.csv"

    utils.write_data_frame_to_csv(frame, file_path)

    assert file_path.read_text() == '"a","b"\n' '"ends\\","b"\n'


def test_write_data_frame_to_csv_keeps_an_embedded_newline_in_one_field(
    tmp_path: pathlib.Path,
) -> None:
    """Tests that a value containing a newline stays a single field."""
    frame = pd.DataFrame({"a": ["line\nbreak"], "b": ["b"]})
    file_path = tmp_path / "newline.csv"

    utils.write_data_frame_to_csv(frame, file_path)

    assert file_path.read_text() == '"a","b"\n' '"line\nbreak","b"\n'


def test_pivot_dataframe():
    """Tests the function `pivot_dataframe`"""
    test_dataframe = pd.DataFrame({"col1": [1, 1, 1], "col2": [2, 2, 2]})

    pivoted_df = utils.pivot_dataframe(
        df=test_dataframe, file_url="test_file.csv"
    )

    assert len(pivoted_df) == 6
    assert sorted(pivoted_df.columns.values.tolist()) == sorted(
        ["_raw_filename", "_row_number", "variable", "value"]
    )


@pytest.mark.parametrize(
    ("input_text", "expected_output"),
    [
        ("aws_key_id='AKIAEXAMPLE'", "aws_key_id='<redacted>'"),
        ("AWS_SECRET_KEY = 'super-secret'", "AWS_SECRET_KEY = '<redacted>'"),
        (
            "AWS_SECRET_ACCESS_KEY = 'even-more-secret'",
            "AWS_SECRET_ACCESS_KEY = '<redacted>'",
        ),
        (
            "DAGSTER_AWS_SECRET_ACCESS_KEY = 'dagster-secret'",
            "DAGSTER_AWS_SECRET_ACCESS_KEY = '<redacted>'",
        ),
        (
            "SOMETHING_else_AWS_SECRET_ACCESS_KEY='multi-secret'",
            "SOMETHING_else_AWS_SECRET_ACCESS_KEY='<redacted>'",
        ),
        ('AWS_KEY_ID = "AKIAEXAMPLE"', 'AWS_KEY_ID = "<redacted>"'),
        ('AWS_SECRET_KEY="another-secret"', 'AWS_SECRET_KEY="<redacted>"'),
        (
            'AWS_SECRET_ACCESS_KEY="double-quoted-secret"',
            'AWS_SECRET_ACCESS_KEY="<redacted>"',
        ),
        ("AWS_KEY_ID = AKIAUNQUOTED", "AWS_KEY_ID = <redacted>"),
        ("AWS_SECRET_KEY=unquoted-secret", "AWS_SECRET_KEY=<redacted>"),
        (
            "PREFIXAWS_SECRET_ACCESS_KEY=unquoted-prefix-secret",
            "PREFIXAWS_SECRET_ACCESS_KEY=<redacted>",
        ),
    ],
)
def test_redact_aws_credentials_patterns(
    input_text: str, expected_output: str
) -> None:
    """Tests each AWS credential redaction pattern."""
    assert utils.redact_aws_credentials(input_text) == expected_output


def test_log_sql() -> None:
    """Tests SQL logging helper emits labeled SQL."""
    logger = mock.MagicMock()

    utils.log_sql(logger, "A LABEL", " SELECT 1 ")

    logger.info.assert_called_once_with("[SQL] A LABEL:\nSELECT 1")


def test_log_sql_redacts_aws_credentials() -> None:
    """Tests SQL logging helper redacts AWS credentials in SQL text."""
    logger = mock.MagicMock()
    sql = " AWS_SECRET_ACCESS_KEY = 'top-secret-value' "

    utils.log_sql(logger, "A LABEL", sql)

    logger.info.assert_called_once_with(
        "[SQL] A LABEL:\nAWS_SECRET_ACCESS_KEY = '<redacted>'"
    )


def test_quote_snowflake_identifier() -> None:
    """Tests Snowflake identifier quoting escapes internal quotes."""
    assert utils.quote_snowflake_identifier('A"BC') == '"A""BC"'


def test_escape_sql_literal() -> None:
    """Tests SQL literal escaping doubles single quotes."""
    assert utils.escape_sql_literal("O'Brien") == "O''Brien"


class TestReplaceNonAlphaNumeric:
    """Tests for utils.replace_non_alpha_numeric."""

    def test_basic_normalization(self) -> None:
        """Spaces and symbols are replaced with underscores, result is uppercased."""
        assert utils.replace_non_alpha_numeric("Hello World!") == "HELLO_WORLD"

    def test_empty_replacement(self) -> None:
        """Empty replacement concatenates alphanumeric runs."""
        assert utils.replace_non_alpha_numeric("a - b", replacement="") == "AB"

    def test_symbol_map_expands_before_replace(self) -> None:
        """Symbol map keys are expanded to words before the non-alnum pass."""
        result = utils.replace_non_alpha_numeric(
            "Spend ($)", symbol_map={"$": "DOLLAR"}
        )
        assert result == "SPEND_DOLLAR"

    def test_alphanumeric_replacement_raises(self) -> None:
        """ValueError is raised when replacement contains alphanumeric characters."""
        with pytest.raises(ValueError, match="non-alphanumeric"):
            utils.replace_non_alpha_numeric("test", replacement="X")

    def test_alphanumeric_replacement_digit_raises(self) -> None:
        """ValueError is raised when replacement contains a digit."""
        with pytest.raises(ValueError, match="non-alphanumeric"):
            utils.replace_non_alpha_numeric("test", replacement="1")

    def test_mixed_replacement_raises(self) -> None:
        """ValueError is raised when replacement mixes valid and invalid chars."""
        with pytest.raises(ValueError, match="non-alphanumeric"):
            utils.replace_non_alpha_numeric("test", replacement="_a")

    def test_non_alnum_replacement_allowed(self) -> None:
        """Non-alphanumeric replacements like hyphen or dot are accepted."""
        assert utils.replace_non_alpha_numeric("a b", replacement="-") == "A-B"
        assert utils.replace_non_alpha_numeric("a b", replacement=".") == "A.B"
