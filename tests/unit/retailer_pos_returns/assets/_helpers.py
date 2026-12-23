"""Shared helpers for retailer POS returns asset tests."""

import dataclasses
import pathlib
import types
from typing import Optional
from unittest import mock

import pandas as pd

import dagster


def create_excel_file(
    tmp_path: pathlib.Path,
    partition_key: str,
    sheets: dict[str, dict[str, list[object]]],
) -> pathlib.Path:
    """An Excel file with the given sheet names and column data."""
    file_path = tmp_path / partition_key
    with pd.ExcelWriter(file_path) as writer:
        for sheet_name, data in sheets.items():
            pd.DataFrame(data).to_excel(
                writer, sheet_name=sheet_name, index=False
            )
    return file_path


@dataclasses.dataclass
class TestResources:
    """Mock resources for asset tests."""

    sftp: mock.Mock
    s3: mock.Mock
    snowflake: mock.Mock


@dataclasses.dataclass
class TestMocks:
    """Mocks used during test execution."""

    context: dagster.AssetExecutionContext
    download: mock.Mock
    copy: mock.Mock


@dataclasses.dataclass
class TestPatchers:
    """Context managers for patching during tests."""

    context_manager: (
        dagster._core.execution.context.invocation.DirectAssetExecutionContext
    )
    download: mock._patch
    copy: mock._patch


class AssetTestSetup:
    """Setup mocks and context for asset tests."""

    partition_key: str
    file_path: pathlib.Path
    common_module: types.ModuleType
    resources: TestResources
    _mocks: Optional[TestMocks]
    _patchers: Optional[TestPatchers]

    def __init__(
        self,
        partition_key: str,
        file_path: pathlib.Path,
        common_module: types.ModuleType,
    ) -> None:
        """Initialize test setup with mocks.

        Args:
            partition_key: The partition key for the asset context.
            file_path: Path to the test file.
            common_module: The _common module to patch.
        """
        self.partition_key = partition_key
        self.file_path = file_path
        self.common_module = common_module
        self.resources = TestResources(
            sftp=mock.Mock(),
            s3=mock.Mock(),
            snowflake=mock.Mock(),
        )
        self._mocks = None
        self._patchers = None

    @property
    def mocks(self) -> TestMocks:
        """Access the initialized mocks."""
        if self._mocks is None:
            raise ValueError("Mocks have not been initialized yet.")
        return self._mocks

    def __enter__(self) -> "AssetTestSetup":
        """Enter context manager."""
        context_manager = dagster.build_asset_context(
            partition_key=self.partition_key
        )
        context = context_manager.__enter__()

        download_patcher = mock.patch.object(
            self.common_module,
            "download_file",
            return_value=self.file_path,
        )
        download_mock = download_patcher.__enter__()

        copy_patcher = mock.patch.object(
            self.common_module, "copy_data_frame_to_snowflake"
        )
        copy_mock = copy_patcher.__enter__()

        self._mocks = TestMocks(
            context=context,
            download=download_mock,
            copy=copy_mock,
        )
        self._patchers = TestPatchers(
            context_manager=context_manager,
            download=download_patcher,
            copy=copy_patcher,
        )

        return self

    def __exit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[types.TracebackType],
    ) -> None:
        """Exit context manager."""
        if self._patchers:
            self._patchers.copy.__exit__(exc_type, exc_val, exc_tb)
            self._patchers.download.__exit__(exc_type, exc_val, exc_tb)
            self._patchers.context_manager.__exit__(exc_type, exc_val, exc_tb)
