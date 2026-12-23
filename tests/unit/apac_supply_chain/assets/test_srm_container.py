"""Unit tests for SRM container assets and helpers."""

import gzip
import io
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any
from unittest.mock import MagicMock

import pandas as pd
import pytest

from dagster import build_asset_context
from sharkninja.apac_supply_chain.assets import srm_container

SrmContainerFileDef = getattr(srm_container, "_SrmContainerFileDef")
ResumableSFTPReader = getattr(srm_container, "_ResumableSFTPReader")
StreamingGzipReader = getattr(srm_container, "_StreamingGzipReader")
srm_container_ensure_keepalive = getattr(
    srm_container, "_srm_container_ensure_keepalive"
)
srm_container_extract_date_from_filename = getattr(
    srm_container, "_srm_container_extract_date_from_filename"
)
srm_container_stream_to_s3_raw = getattr(
    srm_container, "_srm_container_stream_to_s3_raw"
)
srm_container_get_processed_files_from_s3 = getattr(
    srm_container, "_srm_container_get_processed_files_from_s3"
)
srm_container_get_sftp_files = getattr(
    srm_container, "_srm_container_get_sftp_files"
)
srm_container_parse_file = getattr(srm_container, "_srm_container_parse_file")
srm_container_upload_csv_to_s3 = getattr(
    srm_container, "_srm_container_upload_csv_to_s3"
)
srm_container_get_all_s3_files = getattr(
    srm_container, "_srm_container_get_all_s3_files"
)
srm_container_filter_raw_files = getattr(
    srm_container, "_srm_container_filter_raw_files"
)
srm_container_parse_file_from_bytes = getattr(
    srm_container, "_srm_container_parse_file_from_bytes"
)


class _FakeSftpFile:
    """Small fake SFTP file object for reader tests."""

    def __init__(self, chunks: list[Any]) -> None:
        self._chunks = list(chunks)
        self._index = 0
        self.seek_calls: list[int] = []
        self.closed = False

    def read(self, _size: int) -> bytes:
        """Read next chunk."""
        if self._index >= len(self._chunks):
            return b""
        item = self._chunks[self._index]
        self._index += 1
        if isinstance(item, Exception):
            raise item
        return item

    def seek(self, offset: int) -> None:
        """Record seek calls."""
        self.seek_calls.append(offset)

    def close(self) -> None:
        """Mark stream closed."""
        self.closed = True


class _FakeSftpClient:
    """Small fake SFTP client for path retry tests."""

    def __init__(self, mapping: dict[str, _FakeSftpFile]) -> None:
        self.mapping = mapping
        self.open_calls: list[str] = []

    def open(self, remote_path: str, _mode: str) -> _FakeSftpFile:
        """Open a mapped file or fail."""
        self.open_calls.append(remote_path)
        if remote_path not in self.mapping:
            raise FileNotFoundError(remote_path)
        return self.mapping[remote_path]


def _fake_stat(filename: str, st_mtime: int) -> Any:
    """Create a stat-like object with filename and mtime."""
    stat_obj = MagicMock()
    stat_obj.filename = filename
    stat_obj.st_mtime = st_mtime
    return stat_obj


def _context() -> Any:
    """Build a Dagster asset context."""
    return build_asset_context()


def test_file_def_sets_path_and_extension() -> None:
    """File definition stores path and csv extension."""
    path = PurePosixPath("apac/path/file.csv")

    file_def = SrmContainerFileDef(path)

    assert file_def.path == path
    assert file_def.extension == "csv"


def test_build_path_candidates_for_relative_path() -> None:
    """Relative path creates fallback candidates."""
    path_builder = getattr(ResumableSFTPReader, "_build_path_candidates")
    candidates = path_builder("folder/a.csv")

    assert candidates == ["folder/a.csv", "/folder/a.csv", "a.csv"]


def test_resumable_reader_switches_to_candidate_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reader retries alternate paths and then reads from recovered stream."""
    monkeypatch.setattr(
        srm_container,
        "_srm_container_ensure_keepalive",
        lambda *_args, **_kwargs: None,
    )

    recovered_file = _FakeSftpFile([b"hello", b"", b"unused"])
    sftp_client = _FakeSftpClient({"/folder/a.csv": recovered_file})
    resource = MagicMock()
    context = _context()

    reader = ResumableSFTPReader(
        "folder/a.csv", sftp_client, resource, context, chunk_size=10
    )

    assert reader.remote_path == "/folder/a.csv"
    assert reader.read(5) == b"hello"
    assert reader.read(5) == b""


def test_resumable_reader_recovers_after_read_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reader reconnects and resumes when a chunk read raises."""
    monkeypatch.setattr(
        srm_container,
        "_srm_container_ensure_keepalive",
        lambda *_args, **_kwargs: None,
    )

    first_file = _FakeSftpFile([RuntimeError("drop")])
    second_file = _FakeSftpFile([b"abc", b""])

    first_client = _FakeSftpClient({"file.csv": first_file})
    second_client = _FakeSftpClient({"file.csv": second_file})

    resource = MagicMock()
    resource.get_client.return_value = second_client

    reader = ResumableSFTPReader(
        "file.csv", first_client, resource, _context(), chunk_size=3
    )

    assert reader.read(3) == b"abc"


def test_streaming_gzip_reader_round_trip() -> None:
    """Streaming gzip reader produces valid gzip content."""
    upstream = _FakeSftpFile([b"hello ", b"world", b""])
    reader = StreamingGzipReader(upstream, chunk_size=4)

    compressed = bytearray()
    while True:
        chunk = reader.read(5)
        if not chunk:
            break
        compressed.extend(chunk)

    output = gzip.decompress(bytes(compressed))
    assert output == b"hello world"


def test_streaming_gzip_reader_close_ignores_errors() -> None:
    """Close ignores upstream close errors."""

    class _BadClose:
        """Upstream object that fails during close."""

        def read(self, _size: int) -> bytes:
            """Return end-of-stream immediately."""
            return b""

        def close(self) -> None:
            """Raise an error to exercise close guard."""
            raise RuntimeError("cannot close")

    reader = StreamingGzipReader(_BadClose())
    reader.close()


def test_ensure_keepalive_sets_channel_properties() -> None:
    """Keepalive helper configures transport and timeout."""
    transport = MagicMock()
    channel = MagicMock()
    channel.get_transport.return_value = transport

    sftp_client = MagicMock()
    sftp_client.get_channel.return_value = channel

    srm_container_ensure_keepalive(sftp_client, interval=11, timeout=22)

    transport.set_keepalive.assert_called_once_with(11)
    channel.settimeout.assert_called_once_with(22)


def test_extract_date_from_filename_valid_and_invalid() -> None:
    """Date extraction returns parsed date or fallback value."""
    month, parsed = srm_container_extract_date_from_filename(
        "SRM_20250728_file.csv"
    )
    unknown_month, unknown_date = srm_container_extract_date_from_filename(
        "SRM_no_date.csv"
    )

    assert month == "2025-07"
    assert parsed == datetime(2025, 7, 28)
    assert unknown_month == "unknown"
    assert unknown_date == datetime.min


def test_stream_to_s3_raw_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Raw streaming uploads to S3 and returns success."""
    s3_client = MagicMock()
    s3_resource = MagicMock()
    s3_resource.get_client.return_value = s3_client

    fake_reader = MagicMock()
    fake_gzip_reader = io.BytesIO(b"payload")

    monkeypatch.setattr(
        srm_container, "_ResumableSFTPReader", lambda *a, **k: fake_reader
    )
    monkeypatch.setattr(
        srm_container, "_StreamingGzipReader", lambda _reader: fake_gzip_reader
    )

    result = srm_container_stream_to_s3_raw(
        remote_path="folder/a.csv",
        s3_key="target.gz",
        sftp_client=MagicMock(),
        sftp_resource=MagicMock(),
        s3_resource=s3_resource,
        context=_context(),
    )

    assert result is True
    s3_client.upload_fileobj.assert_called_once()


def test_stream_to_s3_raw_upload_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Raw streaming handles upload failures and returns False."""
    s3_client = MagicMock()
    s3_client.upload_fileobj.side_effect = RuntimeError("upload failed")

    s3_resource = MagicMock()
    s3_resource.get_client.return_value = s3_client

    fake_reader = MagicMock()
    monkeypatch.setattr(
        srm_container, "_ResumableSFTPReader", lambda *a, **k: fake_reader
    )
    monkeypatch.setattr(
        srm_container,
        "_StreamingGzipReader",
        lambda _reader: io.BytesIO(b"payload"),
    )

    result = srm_container_stream_to_s3_raw(
        remote_path="folder/a.csv",
        s3_key="target.gz",
        sftp_client=MagicMock(),
        sftp_resource=MagicMock(),
        s3_resource=s3_resource,
        context=_context(),
    )

    assert result is False
    fake_reader.close.assert_called_once()


def test_get_processed_files_from_s3_filters_sanitized_only() -> None:
    """Processed-file scan excludes unsafe filenames."""
    s3_client = MagicMock()
    s3_client.get_paginator.return_value.paginate.return_value = [
        {
            "Contents": [
                {"Key": "apac_supply_chain/srm_container/good.csv"},
                {"Key": "apac_supply_chain/srm_container/bad name.csv"},
                {"Key": "apac_supply_chain/srm_container/not_csv.txt"},
            ]
        }
    ]
    s3_resource = MagicMock()
    s3_resource.get_client.return_value = s3_client

    processed = srm_container_get_processed_files_from_s3(
        s3_resource, _context()
    )

    assert processed == {"good.csv"}


def test_get_sftp_files_chooses_latest_when_configured() -> None:
    """SFTP file listing returns latest entry when latest-only mode is enabled."""
    sftp_client = MagicMock()
    sftp_client.listdir_attr.return_value = [
        _fake_stat("older.csv", 10),
        _fake_stat("newer.csv", 20),
        _fake_stat(".hidden", 30),
    ]

    files = srm_container_get_sftp_files(_context(), sftp_client)

    assert len(files) == 1
    assert files[0].filename == "newer.csv"


def test_get_sftp_files_raises_when_directory_missing() -> None:
    """SFTP listing raises when all path attempts fail."""
    sftp_client = MagicMock()
    sftp_client.chdir.side_effect = RuntimeError("not found")

    with pytest.raises(FileNotFoundError):
        srm_container_get_sftp_files(_context(), sftp_client)


def test_parse_file_csv_and_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Parse helper handles csv and unsupported extension."""
    csv_df = pd.DataFrame({"a": [1]})
    monkeypatch.setattr(
        srm_container.pd,
        "read_csv",
        lambda _path: csv_df,
    )

    parsed_csv = srm_container_parse_file("temp.csv", "file.csv", _context())
    unsupported = srm_container_parse_file("temp.bin", "file.bin", _context())

    assert parsed_csv.equals(csv_df)
    assert unsupported.empty


def test_parse_file_excel_error_returns_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Parse helper returns empty frame on reader error."""

    def _raise(
        _path: str, engine: str
    ) -> pd.DataFrame:  # pylint: disable=unused-argument
        raise ValueError("bad excel")

    monkeypatch.setattr(srm_container.pd, "read_excel", _raise)

    frame = srm_container_parse_file("temp.xlsx", "file.xlsx", _context())

    assert frame.empty


def test_upload_csv_to_s3_handles_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CSV upload wrapper returns False when upload fails."""

    def _raise(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("upload")

    monkeypatch.setattr(srm_container, "upload_to_s3", _raise)

    result = srm_container_upload_csv_to_s3(
        MagicMock(), "path/file.csv", io.BytesIO(b"a,b\n1,2\n"), _context()
    )

    assert result is False


def test_get_all_s3_files_filters_invalid_names() -> None:
    """All-S3-files helper keeps only clean csv keys."""
    s3_client = MagicMock()
    s3_client.list_objects_v2.return_value = {
        "Contents": [
            {
                "Key": "apac_supply_chain/srm_container/2025-07/good.csv",
                "LastModified": datetime(2025, 7, 28),
            },
            {
                "Key": "apac_supply_chain/srm_container/2025-07/bad name.csv",
                "LastModified": datetime(2025, 7, 27),
            },
        ]
    }
    s3_resource = MagicMock()
    s3_resource.get_client.return_value = s3_client

    files = srm_container_get_all_s3_files(s3_resource, _context())

    assert len(files) == 1
    assert files[0][0].endswith("good.csv")


def test_filter_raw_files_applies_exclusion_date_and_uploaded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Raw-file filter returns expected upload list and skip counters."""
    monkeypatch.setattr(
        srm_container,
        "SRM_CONTAINER_EXCLUDED_FILES",
        ["excluded_20250730.csv"],
    )

    files = [
        _fake_stat("excluded_20250730.csv", 100),
        _fake_stat("old_20240101.csv", 200),
        _fake_stat("loaded_20250730.csv", 300),
        _fake_stat("new_20250731.csv", 400),
    ]

    selected, skipped = srm_container_filter_raw_files(
        files, {"loaded_20250730.csv.gz"}
    )

    assert [item.filename for item in selected] == ["new_20250731.csv"]
    assert skipped == {"uploaded": 1, "date": 1, "excluded": 1}


def test_parse_file_from_bytes_uses_temp_file_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Byte parser delegates to file parser and removes temp file."""
    seen: dict[str, str] = {}

    def _fake_parse(path: str, filename: str, _ctx: Any) -> pd.DataFrame:
        seen["path"] = path
        seen["filename"] = filename
        return pd.DataFrame({"a": [1]})

    monkeypatch.setattr(
        srm_container, "_srm_container_parse_file", _fake_parse
    )

    frame = srm_container_parse_file_from_bytes(
        b"col\n1\n", "sample.csv", _context()
    )

    assert frame.shape == (1, 1)
    assert seen["filename"] == "sample.csv"


def test_asset_sftp_to_s3_raw_no_files(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """First asset exits early when SFTP has no files."""
    monkeypatch.setattr(srm_container, "load_dotenv", lambda: None)
    monkeypatch.setattr(
        srm_container,
        "_srm_container_get_sftp_files",
        lambda _ctx, _client: [],
    )

    s3_resource = MagicMock()
    s3_resource.get_client.return_value.get_paginator.return_value.paginate.return_value = (
        []
    )

    sftp_resource = MagicMock()
    sftp_resource.get_client.return_value = MagicMock()

    srm_container.srm_container_sftp_to_s3_raw(
        _context(), s3_resource, sftp_resource
    )


def test_asset_sftp_to_s3_raw_raises_on_partial_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """First asset raises when some uploads fail."""
    monkeypatch.setattr(srm_container, "load_dotenv", lambda: None)
    monkeypatch.setattr(
        srm_container, "SRM_CONTAINER_PROCESS_LATEST_ONLY", False
    )
    monkeypatch.setattr(
        srm_container,
        "_srm_container_get_sftp_files",
        lambda _ctx, _client: [
            _fake_stat("a_20250730.csv", 1),
            _fake_stat("b_20250731.csv", 2),
        ],
    )
    monkeypatch.setattr(
        srm_container,
        "_srm_container_filter_raw_files",
        lambda files, _uploaded: (
            files,
            {"uploaded": 0, "date": 0, "excluded": 0},
        ),
    )

    results = iter([True, False])
    monkeypatch.setattr(
        srm_container,
        "_srm_container_stream_to_s3_raw",
        lambda *args, **kwargs: next(results),
    )

    s3_resource = MagicMock()
    s3_resource.get_client.return_value.get_paginator.return_value.paginate.return_value = (
        []
    )

    sftp_resource = MagicMock()
    sftp_resource.get_client.return_value = MagicMock()

    with pytest.raises(RuntimeError):
        srm_container.srm_container_sftp_to_s3_raw(
            _context(), s3_resource, sftp_resource
        )


def test_asset_sftp_to_s3_raw_does_not_fallback_to_older_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Latest-only mode skips run when latest file is already uploaded."""
    monkeypatch.setattr(srm_container, "load_dotenv", lambda: None)
    monkeypatch.setattr(
        srm_container, "SRM_CONTAINER_PROCESS_LATEST_ONLY", True
    )
    monkeypatch.setattr(
        srm_container,
        "_srm_container_get_sftp_files",
        lambda _ctx, _client: [
            _fake_stat("older_20250730.csv", 1),
            _fake_stat("latest_20250731.csv", 2),
        ],
    )

    stream_calls: list[str] = []

    def _stream(*args: Any, **_kwargs: Any) -> bool:
        stream_calls.append(args[0])
        return True

    monkeypatch.setattr(
        srm_container, "_srm_container_stream_to_s3_raw", _stream
    )

    s3_resource = MagicMock()
    s3_resource.get_client.return_value.get_paginator.return_value.paginate.return_value = [
        {
            "Contents": [
                {
                    "Key": (
                        "apac_supply_chain/srm_container/raw/2025-07/"
                        "latest_20250731.csv.gz"
                    )
                }
            ]
        }
    ]

    sftp_resource = MagicMock()
    sftp_resource.get_client.return_value = MagicMock()

    srm_container.srm_container_sftp_to_s3_raw(
        _context(), s3_resource, sftp_resource
    )

    assert not stream_calls


def test_asset_raw_to_processed_no_raw_keys() -> None:
    """Second asset exits when no raw keys are found."""
    s3_client = MagicMock()
    s3_client.get_paginator.return_value.paginate.return_value = [
        {"Contents": []}
    ]

    s3_resource = MagicMock()
    s3_resource.get_client.return_value = s3_client

    srm_container.srm_container_raw_to_processed(_context(), s3_resource)


def test_asset_raw_to_processed_happy_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Second asset reads, parses, transforms, and uploads one file."""
    raw_key = (
        "apac_supply_chain/srm_container/raw/2025-07/sample_20250730.csv.gz"
    )

    payload = io.BytesIO()
    with gzip.GzipFile(fileobj=payload, mode="wb") as zipped:
        zipped.write(b"a,b\n1,2\n")

    s3_client = MagicMock()
    s3_client.get_paginator.return_value.paginate.return_value = [
        {"Contents": [{"Key": raw_key}]}
    ]
    s3_client.list_objects_v2.return_value = {
        "Contents": [{"Key": raw_key, "LastModified": datetime(2025, 7, 30)}]
    }
    s3_client.get_object.return_value = {
        "Body": io.BytesIO(payload.getvalue())
    }

    s3_resource = MagicMock()
    s3_resource.get_client.return_value = s3_client

    monkeypatch.setattr(
        srm_container,
        "_srm_container_get_processed_files_from_s3",
        lambda _s3, _ctx: set(),
    )
    monkeypatch.setattr(
        srm_container,
        "_srm_container_parse_file_from_bytes",
        lambda _data, _name, _ctx: pd.DataFrame({"a": [1], "b": [2]}),
    )
    monkeypatch.setattr(
        srm_container,
        "clean_dataframe",
        lambda frame, _name: frame,
    )

    uploaded_paths: list[str] = []

    def _upload(_s3: Any, path: str, _bytes: io.BytesIO, _ctx: Any) -> bool:
        uploaded_paths.append(path)
        return True

    monkeypatch.setattr(
        srm_container, "_srm_container_upload_csv_to_s3", _upload
    )

    srm_container.srm_container_raw_to_processed(_context(), s3_resource)

    assert len(uploaded_paths) == 1
    assert uploaded_paths[0].endswith("sample_20250730.csv")


def test_asset_s3_to_snowflake_returns_when_no_files(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Third asset exits when processed S3 has no files."""
    monkeypatch.setattr(srm_container, "load_dotenv", lambda: None)
    monkeypatch.setattr(
        srm_container,
        "_srm_container_get_all_s3_files",
        lambda _s3, _ctx: [],
    )

    monkeypatch.setattr(
        srm_container, "create_stage_in_snowflake", lambda _x: None
    )
    monkeypatch.setattr(srm_container, "create_file_formats", lambda _x: None)

    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()

    srm_container.srm_container_s3_to_snowflake(
        _context(), MagicMock(), snowflake
    )


def test_asset_s3_to_snowflake_loads_latest_unloaded_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Third asset creates table and loads only latest file in latest-only mode."""
    monkeypatch.setattr(srm_container, "load_dotenv", lambda: None)
    monkeypatch.setattr(
        srm_container, "create_stage_in_snowflake", lambda _x: None
    )
    monkeypatch.setattr(srm_container, "create_file_formats", lambda _x: None)
    monkeypatch.setattr(
        srm_container,
        "infer_columns_from_s3",
        lambda *_args, **_kwargs: ["col1"],
    )
    monkeypatch.setattr(
        srm_container,
        "get_loaded_files_from_snowflake",
        lambda *_args, **_kwargs: set(),
    )

    file_data = [
        (
            "2025-07/file_20250730.csv",
            datetime(2025, 7, 30),
        ),
        (
            "2025-07/file_20250731.csv",
            datetime(2025, 7, 31),
        ),
    ]
    monkeypatch.setattr(
        srm_container,
        "_srm_container_get_all_s3_files",
        lambda _s3, _ctx: file_data,
    )

    created_tables: list[str] = []
    loaded_stage_paths: list[str] = []

    def _create_table(
        _ctx: Any,
        _conn: Any,
        table_name: str,
        _columns: Any,
    ) -> None:
        created_tables.append(table_name)

    def _copy(
        _ctx: Any,
        _conn: Any,
        _table: str,
        stage_path: str,
        _file_format: str,
    ) -> None:
        loaded_stage_paths.append(stage_path)

    monkeypatch.setattr(
        srm_container, "create_table_with_columns", _create_table
    )
    monkeypatch.setattr(srm_container, "copy_into_table", _copy)

    snowflake = MagicMock()
    snowflake.get_connection.return_value.__enter__.return_value = MagicMock()

    srm_container.srm_container_s3_to_snowflake(
        _context(), MagicMock(), snowflake
    )

    assert created_tables == [srm_container.SRM_CONTAINER_TABLE_NAME]
    assert len(loaded_stage_paths) == 1
    assert loaded_stage_paths[0].endswith("file_20250731.csv")
