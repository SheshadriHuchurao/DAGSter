"""Unit tests for new_horizon_raw stage module."""

import importlib
import sys
import types
from dataclasses import dataclass
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest


@dataclass(frozen=True)
class _TransferRetryConfig:
    chunk_size: int
    max_retries: int
    keepalive_interval: int
    sftp_timeout: int


@dataclass(frozen=True)
class _SftpTransferResources:
    sftp_client: object
    sftp_resource: object
    s3_resource: object
    bucket: str


@dataclass(frozen=True)
class _SftpBatchUploadConfig:
    sftp_folder: str
    s3_key_fn: object


def _load_module(monkeypatch):
    fake_dagster = types.ModuleType("dagster")
    fake_dagster.AssetExecutionContext = object
    monkeypatch.setitem(sys.modules, "dagster", fake_dagster)

    fake_common_constants = types.ModuleType("sharkninja.common.constants")
    fake_common_constants.BUCKET = "test-bucket"
    monkeypatch.setitem(
        sys.modules, "sharkninja.common.constants", fake_common_constants
    )

    fake_etl = types.ModuleType("sharkninja.apac_supply_chain.resources.etl")
    fake_etl.TransferRetryConfig = _TransferRetryConfig
    fake_etl.SftpTransferResources = _SftpTransferResources
    fake_etl.SftpBatchUploadConfig = _SftpBatchUploadConfig
    fake_etl.ensure_sftp_keepalive = MagicMock()
    fake_etl.get_sftp_files = MagicMock()
    fake_etl.upload_sftp_batch_to_s3 = MagicMock()
    monkeypatch.setitem(
        sys.modules, "sharkninja.apac_supply_chain.resources.etl", fake_etl
    )

    fake_utils = types.ModuleType(
        "sharkninja.apac_supply_chain.resources.utils"
    )
    fake_utils.sanitize_name = lambda name: name.replace(" ", "_")
    monkeypatch.setitem(
        sys.modules, "sharkninja.apac_supply_chain.resources.utils", fake_utils
    )

    fake_sftp = types.ModuleType("sharkninja.common.sftp")
    fake_sftp.Resource = object
    monkeypatch.setitem(sys.modules, "sharkninja.common.sftp", fake_sftp)

    sys.modules.pop(
        "sharkninja.apac_supply_chain.resources.new_horizon_raw", None
    )
    module = importlib.import_module(
        "sharkninja.apac_supply_chain.resources.new_horizon_raw"
    )
    return importlib.reload(module)


def _ctx():
    context = MagicMock()
    context.log = MagicMock()
    return context


def test_run_sftp_to_s3_raw_stage_no_files(monkeypatch):
    """Returns early when SFTP contains no files."""

    module = _load_module(monkeypatch)
    context = _ctx()

    sftp_client = MagicMock()
    sftp_resource = MagicMock()
    sftp_resource.username = "user1234"
    sftp_resource.host = "example"
    sftp_resource.get_client.return_value = sftp_client

    s3_resource = MagicMock()
    s3_resource.get_client.return_value.get_paginator.return_value.paginate.return_value = (
        []
    )

    module.get_sftp_files.return_value = []

    cfg = {
        "config_name": "cfg",
        "sftp_folder": "/in",
        "daily_raw_s3_base_path": "raw/daily",
        "history_raw_s3_base_path": "raw/history",
    }

    params = module.RawStageParams(
        context=context,
        s3_resource=s3_resource,
        sftp_resource=sftp_resource,
        cfg=cfg,
        run=module.RawRunParams(run_type="daily", date_folder="2026-06-18"),
    )

    module.run_sftp_to_s3_raw_stage(params)

    module.ensure_sftp_keepalive.assert_called_once()
    sftp_client.close.assert_called_once()
    module.upload_sftp_batch_to_s3.assert_not_called()


def test_run_sftp_to_s3_raw_stage_uploads_eligible_file(monkeypatch):
    """Uploads the not-yet-uploaded file from the SFTP listing."""

    module = _load_module(monkeypatch)
    context = _ctx()

    file_a = SimpleNamespace(filename="A File", st_mtime=1)
    file_b = SimpleNamespace(filename="B File", st_mtime=1)

    sftp_client = MagicMock()
    sftp_resource = MagicMock()
    sftp_resource.username = "user1234"
    sftp_resource.host = "example"
    sftp_resource.get_client.return_value = sftp_client

    s3_resource = MagicMock()
    paginator = s3_resource.get_client.return_value.get_paginator.return_value
    paginator.paginate.return_value = [
        {"Contents": [{"Key": "raw/daily/2026-06-18/A_File.gz"}]}
    ]

    module.get_sftp_files.return_value = [file_a, file_b]
    module.upload_sftp_batch_to_s3.return_value = 1

    cfg = {
        "config_name": "cfg",
        "sftp_folder": "/in",
        "daily_raw_s3_base_path": "raw/daily",
        "history_raw_s3_base_path": "raw/history",
    }

    params = module.RawStageParams(
        context=context,
        s3_resource=s3_resource,
        sftp_resource=sftp_resource,
        cfg=cfg,
        run=module.RawRunParams(run_type="daily", date_folder="2026-06-18"),
    )

    module.run_sftp_to_s3_raw_stage(params)

    sent_files = module.upload_sftp_batch_to_s3.call_args.args[1]
    assert len(sent_files) == 1
    assert sent_files[0].filename == "B File"


@pytest.mark.parametrize("full_refresh", [True, False])
def test_history_start_date_filters_history_files(monkeypatch, full_refresh):
    """History flow only uploads files on/after history_start_date."""

    module = _load_module(monkeypatch)
    context = _ctx()

    ts_old = datetime(2026, 6, 17, tzinfo=timezone.utc).timestamp()
    ts_new = datetime(2026, 6, 18, tzinfo=timezone.utc).timestamp()
    old_file = SimpleNamespace(filename="old", st_mtime=ts_old)
    new_file = SimpleNamespace(filename="new", st_mtime=ts_new)

    sftp_client = MagicMock()
    sftp_resource = MagicMock()
    sftp_resource.username = "user1234"
    sftp_resource.host = "example"
    sftp_resource.get_client.return_value = sftp_client

    s3_resource = MagicMock()
    paginator = s3_resource.get_client.return_value.get_paginator.return_value
    paginator.paginate.return_value = [{"Contents": []}]

    module.get_sftp_files.return_value = [old_file, new_file]
    module.upload_sftp_batch_to_s3.return_value = 1

    cfg = {
        "config_name": "cfg",
        "sftp_folder": "/in",
        "daily_raw_s3_base_path": "raw/daily",
        "history_raw_s3_base_path": "raw/history",
        "history_start_date": "2026-06-18",
        "full_refresh": full_refresh,
    }

    params = module.RawStageParams(
        context=context,
        s3_resource=s3_resource,
        sftp_resource=sftp_resource,
        cfg=cfg,
        run=module.RawRunParams(run_type="history", date_folder="2026"),
    )

    module.run_sftp_to_s3_raw_stage(params)

    sent_files = module.upload_sftp_batch_to_s3.call_args.args[1]
    assert len(sent_files) == 1
    assert sent_files[0].filename == "new"


def test_full_refresh_history_skips_already_uploaded_raw_files(monkeypatch):
    """History full_refresh reruns should skip already uploaded raw gz files."""

    module = _load_module(monkeypatch)
    context = _ctx()

    file_a = SimpleNamespace(filename="A File", st_mtime=1)
    file_b = SimpleNamespace(filename="B File", st_mtime=1)

    sftp_client = MagicMock()
    sftp_resource = MagicMock()
    sftp_resource.username = "user1234"
    sftp_resource.host = "example"
    sftp_resource.get_client.return_value = sftp_client

    s3_resource = MagicMock()
    paginator = s3_resource.get_client.return_value.get_paginator.return_value
    paginator.paginate.return_value = [
        {"Contents": [{"Key": "raw/history/2026/A_File.gz"}]}
    ]

    module.get_sftp_files.return_value = [file_a, file_b]
    module.upload_sftp_batch_to_s3.return_value = 1

    cfg = {
        "config_name": "cfg",
        "sftp_folder": "/in",
        "daily_raw_s3_base_path": "raw/daily",
        "history_raw_s3_base_path": "raw/history",
        "full_refresh": True,
    }

    params = module.RawStageParams(
        context=context,
        s3_resource=s3_resource,
        sftp_resource=sftp_resource,
        cfg=cfg,
        run=module.RawRunParams(run_type="history", date_folder="2026"),
    )

    module.run_sftp_to_s3_raw_stage(params)

    sent_files = module.upload_sftp_batch_to_s3.call_args.args[1]
    assert len(sent_files) == 1
    assert sent_files[0].filename == "B File"


def test_history_weekday_filter_accepts_filename_monday(monkeypatch):
    """History weekday filter should allow Monday date encoded in filename."""

    module = _load_module(monkeypatch)
    context = _ctx()

    # Timestamp is Sunday UTC, but filename date is Monday.
    file_obj = SimpleNamespace(
        filename="h_d_and_s_review_weekly_27_1_20260803.csv.zip",
        st_mtime=datetime(2026, 8, 2, 20, 17, tzinfo=timezone.utc).timestamp(),
    )

    sftp_client = MagicMock()
    sftp_resource = MagicMock()
    sftp_resource.username = "user1234"
    sftp_resource.host = "example"
    sftp_resource.get_client.return_value = sftp_client

    s3_resource = MagicMock()
    paginator = s3_resource.get_client.return_value.get_paginator.return_value
    paginator.paginate.return_value = [{"Contents": []}]

    module.get_sftp_files.return_value = [file_obj]
    module.upload_sftp_batch_to_s3.return_value = 1

    cfg = {
        "config_name": "cfg",
        "sftp_folder": "/in",
        "daily_raw_s3_base_path": "raw/daily",
        "history_raw_s3_base_path": "raw/history",
        "history_and_incremental_allowed_weekdays": [0],
    }

    params = module.RawStageParams(
        context=context,
        s3_resource=s3_resource,
        sftp_resource=sftp_resource,
        cfg=cfg,
        run=module.RawRunParams(run_type="history", date_folder="2026"),
    )

    module.run_sftp_to_s3_raw_stage(params)

    sent_files = module.upload_sftp_batch_to_s3.call_args.args[1]
    assert len(sent_files) == 1
    assert sent_files[0].filename == file_obj.filename


def test_history_weekday_filter_rejects_disallowed_filename_weekday(
    monkeypatch,
):
    """A parseable filename weekday takes precedence over SFTP metadata."""

    module = _load_module(monkeypatch)
    file_obj = SimpleNamespace(
        # Tuesday filename, Monday metadata timestamp.
        filename="h_d_and_s_review_weekly_27_1_20260804.csv.zip",
        st_mtime=datetime(2026, 8, 3, 20, 17, tzinfo=timezone.utc).timestamp(),
    )

    filter_eligible_files = getattr(module, "_filter_eligible_files")
    eligible_files = filter_eligible_files(
        _ctx(),
        {
            "run_type": "history",
            "config_name": "cfg",
            "allowed_weekdays": {0},
            "min_file_age_seconds": 0,
        },
        [file_obj],
    )

    assert eligible_files == []
