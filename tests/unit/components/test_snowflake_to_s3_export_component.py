"""Unit tests for the Snowflake-to-S3 export component."""

# pylint: disable=protected-access

from __future__ import annotations

import gzip
import os
from typing import Any
from unittest import mock

import pandas as pd
import pytest

import dagster as dg
from sharkninja.common import constants
from sharkninja.components import (
    _export_utils,
    snowflake_to_s3_export_component,
)

_Spec = snowflake_to_s3_export_component.SnowflakeToS3ReportSpec
_DEFAULT_QUERY = "SELECT 1 AS a"


def _basic_spec(
    name: str = "My Report",
    s3_prefix: str = "exports/my_report",
    **overrides: Any,
) -> Any:
    """Builds a minimal `SnowflakeToS3ReportSpec`."""
    return _Spec(
        name=name, query=_DEFAULT_QUERY, s3_prefix=s3_prefix, **overrides
    )


def _make_context(
    s3_client: Any,
    bucket: str = "my-bucket",
    connection: Any = None,
) -> snowflake_to_s3_export_component._ReportContext:
    """Builds a `_ReportContext` with mocked connection and logger."""
    return snowflake_to_s3_export_component._ReportContext(
        connection=connection or mock.MagicMock(),
        s3_client=s3_client,
        bucket=bucket,
        logger=mock.MagicMock(),
    )


def _patch_read_sql(chunks: list[pd.DataFrame]) -> Any:
    """Patches `pd.read_sql` in `_export_utils` to yield the given chunks."""
    return mock.patch.object(
        _export_utils.pd, "read_sql", return_value=iter(chunks)
    )


class TestBuildJob:
    """Tests for ``build_snowflake_to_s3_export_job``."""

    def test_returns_job_with_expected_name_and_tag(self) -> None:
        """The job is named ``{name}_job`` and tagged with the domain."""
        job = (
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="my_export",
                reports=[_basic_spec()],
            )
        )
        assert isinstance(job, dg.JobDefinition)
        assert job.name == "my_export_job"
        assert job.tags["domain"] == "my_export"

    def test_includes_one_op_per_report_plus_timestamp(self) -> None:
        """A job has a timestamp op plus one report op per report."""
        reports = [
            _basic_spec(name="Report A", s3_prefix="a"),
            _basic_spec(name="Report B", s3_prefix="b"),
        ]
        job = (
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="multi", reports=reports
            )
        )
        op_names = {node.name for node in job.graph.node_defs}
        assert "multi_generate_timestamp" in op_names
        assert "multi_export_report_a" in op_names
        assert "multi_export_report_b" in op_names

    def test_rejects_empty_reports(self) -> None:
        """An empty reports list raises ``ValueError``."""
        with pytest.raises(ValueError, match="At least one report"):
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="x", reports=[]
            )

    def test_rejects_duplicate_report_names(self) -> None:
        """Reports whose slugified names collide are rejected."""
        reports = [
            _basic_spec(name="Foo Bar", s3_prefix="a"),
            _basic_spec(name="foo  bar", s3_prefix="b"),
        ]
        with pytest.raises(ValueError, match="Duplicate report name"):
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="x", reports=reports
            )

    def test_rejects_unsupported_file_format(self) -> None:
        """Unsupported default file formats are rejected up front."""
        with pytest.raises(ValueError, match="Unsupported file format"):
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="x",
                reports=[_basic_spec()],
                config=snowflake_to_s3_export_component.S3ExportConfig(
                    file_format="parquet",
                ),
            )

    def test_rejects_unsupported_mode(self) -> None:
        """An invalid mode at the job level is rejected."""
        with pytest.raises(ValueError, match="Unsupported mode"):
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="x",
                reports=[_basic_spec()],
                config=snowflake_to_s3_export_component.S3ExportConfig(
                    mode="bogus",
                ),
            )

    def test_rejects_copy_into_without_stage(self) -> None:
        """COPY INTO mode requires a Snowflake stage."""
        with pytest.raises(ValueError, match="requires a Snowflake `stage`"):
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="x",
                reports=[_basic_spec(mode="copy_into")],
            )

    def test_rejects_copy_into_with_xlsx(self) -> None:
        """COPY INTO mode rejects xlsx output."""
        with pytest.raises(ValueError, match="COPY INTO mode supports only"):
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="x",
                reports=[
                    _basic_spec(
                        mode="copy_into",
                        stage="@s.public.stg",
                        file_format="xlsx",
                    )
                ],
            )

    def test_accepts_copy_into_with_stage(self) -> None:
        """A valid COPY INTO report is accepted."""
        job = (
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="x",
                reports=[_basic_spec(mode="copy_into", stage="@s.public.stg")],
            )
        )
        assert isinstance(job, dg.JobDefinition)


class TestRunStreamReport:
    """Tests for the streaming report execution path."""

    def test_streams_csv_and_uploads_with_expected_key(self) -> None:
        """A CSV report streams to a temp file and uploads via upload_file."""
        s3_client = mock.MagicMock()
        report = _basic_spec(file_format="csv")
        config = snowflake_to_s3_export_component.S3ExportConfig(
            bucket="my-bucket"
        )
        config = snowflake_to_s3_export_component._resolve_config(config)
        # Capture what gets uploaded by reading the temp file in the mock.
        captured: dict[str, Any] = {}

        def fake_upload(**kwargs: Any) -> None:
            with open(kwargs["Filename"], "rb") as handle:
                captured["body"] = handle.read()
            captured["Bucket"] = kwargs["Bucket"]
            captured["Key"] = kwargs["Key"]
            captured["ExtraArgs"] = kwargs["ExtraArgs"]

        s3_client.upload_file.side_effect = fake_upload
        with _patch_read_sql([pd.DataFrame({"a": [1, 2]})]):
            metadata = snowflake_to_s3_export_component._run_stream_report(
                _make_context(s3_client),
                report=report,
                timestamp="20260101_120000",
                config=config,
            )

        assert captured["Bucket"] == "my-bucket"
        assert captured["Key"].endswith(
            "exports/my_report/my_report_20260101_120000.csv"
        )
        assert captured["ExtraArgs"]["ContentType"] == "text/csv"
        assert captured["body"] == b"a\n1\n2\n"
        assert metadata["mode"] == "stream"
        assert metadata["rows"] == 2
        assert metadata["columns"] == 1
        assert metadata["format"] == "csv"

    def test_gzip_csv_payload_is_compressed(self) -> None:
        """A ``csv.gz`` report uploads gzip-compressed bytes."""
        s3_client = mock.MagicMock()
        report = _basic_spec(file_format="csv.gz")
        config = snowflake_to_s3_export_component._resolve_config(
            snowflake_to_s3_export_component.S3ExportConfig(bucket="b")
        )
        captured: dict[str, Any] = {}

        def fake_upload(**kwargs: Any) -> None:
            with open(kwargs["Filename"], "rb") as handle:
                captured["body"] = handle.read()
            captured["Key"] = kwargs["Key"]

        s3_client.upload_file.side_effect = fake_upload
        with _patch_read_sql([pd.DataFrame({"a": [1]})]):
            snowflake_to_s3_export_component._run_stream_report(
                _make_context(s3_client, bucket="b"),
                report=report,
                timestamp="20260101_000000",
                config=config,
            )

        assert captured["Key"].endswith(".csv.gz")
        assert gzip.decompress(captured["body"]) == b"a\n1\n"

    def test_dispatches_via_run_report(self) -> None:
        """`_run_report` dispatches to the stream path by default."""
        s3_client = mock.MagicMock()
        report = _basic_spec(file_format="csv")
        config = snowflake_to_s3_export_component._resolve_config(
            snowflake_to_s3_export_component.S3ExportConfig(bucket="b")
        )
        with _patch_read_sql([pd.DataFrame({"a": [1]})]):
            metadata = snowflake_to_s3_export_component._run_report(
                _make_context(s3_client, bucket="b"),
                report=report,
                timestamp="20260101_000000",
                config=config,
            )
        assert metadata["mode"] == "stream"
        assert "duration_seconds" in metadata
        assert metadata["duration_seconds"] >= 0

    def test_run_report_logs_and_reraises_on_failure(self) -> None:
        """Failures are logged via `logger.exception` and re-raised."""
        s3_client = mock.MagicMock()
        report = _basic_spec(file_format="csv")
        config = snowflake_to_s3_export_component._resolve_config(
            snowflake_to_s3_export_component.S3ExportConfig(bucket="b")
        )
        mock_logger = mock.MagicMock()
        ctx = snowflake_to_s3_export_component._ReportContext(
            connection=mock.MagicMock(),
            s3_client=s3_client,
            bucket="b",
            logger=mock_logger,
        )
        with mock.patch.object(
            _export_utils.pd, "read_sql", side_effect=RuntimeError("boom")
        ):
            with pytest.raises(RuntimeError, match="boom"):
                snowflake_to_s3_export_component._run_report(
                    ctx,
                    report=report,
                    timestamp="20260101_000000",
                    config=config,
                )
        mock_logger.exception.assert_called_once()


class TestRunCopyIntoReport:
    """Tests for the COPY INTO server-side unload path."""

    def test_executes_copy_into_and_returns_metadata(self) -> None:
        """COPY INTO executes the unload SQL and returns row/byte totals."""
        cursor = mock.MagicMock()
        cursor.fetchall.return_value = [(123, 4567, 890)]
        connection = mock.MagicMock()
        connection.cursor.return_value = cursor
        report = _basic_spec(
            file_format="csv.gz",
            mode="copy_into",
            stage="@db.schema.stg",
        )
        config = snowflake_to_s3_export_component._resolve_config(
            snowflake_to_s3_export_component.S3ExportConfig(
                bucket="b", mode="copy_into", stage="@db.schema.stg"
            )
        )
        ctx = _make_context(
            mock.MagicMock(), bucket="b", connection=connection
        )
        metadata = snowflake_to_s3_export_component._run_copy_into_report(
            ctx, report=report, timestamp="20260101_000000", config=config
        )
        executed_sql = cursor.execute.call_args.args[0]
        assert "COPY INTO @db.schema.stg/" in executed_sql
        assert "COMPRESSION = GZIP" in executed_sql
        assert "SINGLE = TRUE" in executed_sql
        assert metadata["mode"] == "copy_into"
        assert metadata["rows"] == 123
        assert metadata["bytes"] == 890
        assert metadata["stage_path"].startswith("@db.schema.stg/")

    def test_multi_file_unload_sums_rows_and_bytes(self) -> None:
        """SINGLE = FALSE results sum rows_unloaded and output_bytes."""
        cursor = mock.MagicMock()
        # Multi-file Snowflake layout:
        #   [file_name, rows_unloaded, input_bytes, output_bytes, ...]
        cursor.fetchall.return_value = [
            ("file_0_0_0.csv.gz", 100, 1000, 200),
            ("file_0_0_1.csv.gz", 50, 500, 100),
        ]
        connection = mock.MagicMock()
        connection.cursor.return_value = cursor
        report = _basic_spec(
            file_format="csv.gz",
            mode="copy_into",
            stage="@s.p.stg",
            single_file=False,
        )
        config = snowflake_to_s3_export_component._resolve_config(
            snowflake_to_s3_export_component.S3ExportConfig(
                bucket="b", mode="copy_into", stage="@s.p.stg"
            )
        )
        metadata = snowflake_to_s3_export_component._run_copy_into_report(
            _make_context(mock.MagicMock(), bucket="b", connection=connection),
            report=report,
            timestamp="20260101_000000",
            config=config,
        )
        executed_sql = cursor.execute.call_args.args[0]
        assert "SINGLE = FALSE" in executed_sql
        assert metadata["rows"] == 150
        assert metadata["bytes"] == 300


class TestPurgeS3Prefix:
    """Tests for the S3 prefix purge helper."""

    def test_deletes_all_objects_under_prefix(self) -> None:
        """Every object listed under the prefix is deleted."""
        s3_client = mock.MagicMock()
        s3_client.get_paginator.return_value.paginate.return_value = iter(
            [
                {
                    "Contents": [
                        {"Key": "env/exports/a.csv"},
                        {"Key": "env/exports/b.csv"},
                    ]
                },
            ]
        )
        s3_client.delete_objects.return_value = {}
        deleted = snowflake_to_s3_export_component._purge_s3_prefix(
            s3_client=s3_client,
            bucket="bkt",
            prefix="env/exports/",
            logger=mock.MagicMock(),
        )
        assert deleted == 2
        s3_client.delete_objects.assert_called_once_with(
            Bucket="bkt",
            Delete={
                "Objects": [
                    {"Key": "env/exports/a.csv"},
                    {"Key": "env/exports/b.csv"},
                ],
                "Quiet": True,
            },
        )

    def test_no_objects_returns_zero(self) -> None:
        """An empty listing returns zero and skips ``delete_objects``."""
        s3_client = mock.MagicMock()
        s3_client.get_paginator.return_value.paginate.return_value = iter(
            [{"Contents": []}]
        )
        deleted = snowflake_to_s3_export_component._purge_s3_prefix(
            s3_client=s3_client,
            bucket="bkt",
            prefix="env/exports/",
            logger=mock.MagicMock(),
        )
        assert deleted == 0
        s3_client.delete_objects.assert_not_called()

    def test_raises_when_prefix_missing_trailing_slash(self) -> None:
        """A prefix without a trailing slash is rejected as unsafe."""
        with pytest.raises(ValueError, match="must end with '/'"):
            snowflake_to_s3_export_component._purge_s3_prefix(
                s3_client=mock.MagicMock(),
                bucket="bkt",
                prefix="env/exports",
                logger=mock.MagicMock(),
            )

    def test_raises_on_delete_errors(self) -> None:
        """A non-empty ``Errors`` response surfaces as ``RuntimeError``."""
        s3_client = mock.MagicMock()
        s3_client.get_paginator.return_value.paginate.return_value = iter(
            [{"Contents": [{"Key": "env/exports/a.csv"}]}]
        )
        s3_client.delete_objects.return_value = {
            "Errors": [{"Key": "env/exports/a.csv", "Code": "AccessDenied"}]
        }
        with pytest.raises(RuntimeError, match="Failed to delete"):
            snowflake_to_s3_export_component._purge_s3_prefix(
                s3_client=s3_client,
                bucket="bkt",
                prefix="env/exports/",
                logger=mock.MagicMock(),
            )


class TestStreamReportPurge:
    """Tests for ``purge_before_upload`` behavior in stream mode."""

    def test_purge_runs_before_upload_when_enabled(self) -> None:
        """When enabled, the prefix is listed and cleared before upload."""
        s3_client = mock.MagicMock()
        s3_client.get_paginator.return_value.paginate.return_value = iter(
            [{"Contents": [{"Key": "stale.csv"}]}]
        )
        s3_client.delete_objects.return_value = {}
        report = _basic_spec(file_format="csv", purge_before_upload=True)
        config = snowflake_to_s3_export_component._resolve_config(
            snowflake_to_s3_export_component.S3ExportConfig(bucket="b")
        )
        with _patch_read_sql([pd.DataFrame({"a": [1]})]):
            metadata = snowflake_to_s3_export_component._run_stream_report(
                _make_context(s3_client, bucket="b"),
                report=report,
                timestamp="20260101_000000",
                config=config,
            )
        s3_client.delete_objects.assert_called_once()
        s3_client.upload_file.assert_called_once()
        assert metadata["purged_objects"] == 1

    def test_purge_skipped_when_disabled(self) -> None:
        """Default ``purge_before_upload=False`` does not touch S3."""
        s3_client = mock.MagicMock()
        report = _basic_spec(file_format="csv")
        config = snowflake_to_s3_export_component._resolve_config(
            snowflake_to_s3_export_component.S3ExportConfig(bucket="b")
        )
        with _patch_read_sql([pd.DataFrame({"a": [1]})]):
            metadata = snowflake_to_s3_export_component._run_stream_report(
                _make_context(s3_client, bucket="b"),
                report=report,
                timestamp="20260101_000000",
                config=config,
            )
        s3_client.delete_objects.assert_not_called()
        s3_client.get_paginator.assert_not_called()
        assert metadata["purged_objects"] == 0

    def test_purge_inherited_from_config(self) -> None:
        """A per-report ``purge_before_upload`` triggers the purge."""
        s3_client = mock.MagicMock()
        s3_client.get_paginator.return_value.paginate.return_value = iter(
            [{"Contents": []}]
        )
        report = _basic_spec(file_format="csv", purge_before_upload=True)
        config = snowflake_to_s3_export_component._resolve_config(
            snowflake_to_s3_export_component.S3ExportConfig(bucket="b")
        )
        with _patch_read_sql([pd.DataFrame({"a": [1]})]):
            snowflake_to_s3_export_component._run_stream_report(
                _make_context(s3_client, bucket="b"),
                report=report,
                timestamp="20260101_000000",
                config=config,
            )
        s3_client.get_paginator.assert_called_once_with("list_objects_v2")

    def test_rejects_purge_with_copy_into_mode(self) -> None:
        """``purge_before_upload`` is rejected when mode is ``copy_into``."""
        with pytest.raises(ValueError, match="`stream` mode only"):
            snowflake_to_s3_export_component.build_snowflake_to_s3_export_job(
                name="x",
                reports=[
                    _basic_spec(
                        mode="copy_into",
                        stage="@s.p.stg",
                        purge_before_upload=True,
                    )
                ],
                config=snowflake_to_s3_export_component.S3ExportConfig(
                    mode="copy_into", stage="@s.p.stg"
                ),
            )


class TestBuildPurgePrefix:
    """Tests for ``_build_purge_prefix``."""

    def test_prefix_has_trailing_slash(self) -> None:
        """The folder-style prefix always ends with ``/``."""
        prefix = snowflake_to_s3_export_component._build_purge_prefix(
            "exports/my_report"
        )
        assert prefix.endswith("exports/my_report/")
        assert "//" not in prefix


class TestS3KeyConstruction:
    """Tests for S3 key construction helpers."""

    def test_key_includes_env_prefix(self) -> None:
        """The env-scoped path is included in the constructed key."""
        key = snowflake_to_s3_export_component._build_s3_key(
            "exports/my_report", "file.csv"
        )
        assert key.endswith("exports/my_report/file.csv")
        assert key.startswith(
            str(snowflake_to_s3_export_component.env_id.path).strip("/")
        )

    def test_key_strips_surrounding_slashes(self) -> None:
        """Leading and trailing slashes in the prefix are stripped."""
        key = snowflake_to_s3_export_component._build_s3_key(
            "/exports/my_report/", "file.csv"
        )
        assert "//" not in key
        assert key.endswith("exports/my_report/file.csv")


class TestResolveBucket:
    """Tests for ``_resolve_bucket`` env indirection support."""

    def test_returns_none_when_unset(self) -> None:
        """Returning ``None`` lets the caller fall back to the default."""
        assert snowflake_to_s3_export_component._resolve_bucket(None) is None

    def test_returns_literal_string(self) -> None:
        """A literal string bucket name is returned unchanged."""
        assert (
            snowflake_to_s3_export_component._resolve_bucket("my-bucket")
            == "my-bucket"
        )

    def test_resolves_env_indirection(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The ``env:NAME`` form is resolved against the environment."""
        monkeypatch.setenv("MY_BUCKET_VAR", "resolved-bucket")
        assert (
            snowflake_to_s3_export_component._resolve_bucket(
                "env:MY_BUCKET_VAR"
            )
            == "resolved-bucket"
        )

    def test_raises_on_unset_env_indirection(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unset env var for indirection raises ``ValueError``."""
        monkeypatch.delenv("UNSET_BUCKET_VAR", raising=False)
        with pytest.raises(ValueError, match="unset"):
            snowflake_to_s3_export_component._resolve_bucket(
                "env:UNSET_BUCKET_VAR"
            )


class TestResolveConfig:
    """Tests for ``_resolve_config`` defaulting behavior."""

    def test_defaults_to_new_aws_bucket(self) -> None:
        """An unspecified bucket falls back to ``NEW_AWS_BUCKET``."""
        resolved = snowflake_to_s3_export_component._resolve_config(None)
        assert resolved.bucket == constants.NEW_AWS_BUCKET
        assert resolved.mode == "stream"

    def test_preserves_explicit_bucket(self) -> None:
        """An explicit bucket value is preserved."""
        config = snowflake_to_s3_export_component.S3ExportConfig(
            bucket="explicit-bucket",
        )
        resolved = snowflake_to_s3_export_component._resolve_config(config)
        assert resolved.bucket == "explicit-bucket"


class TestExportUtils:
    """Tests for the shared export helpers."""

    @pytest.mark.parametrize(
        "raw,expected",
        [
            ("My Report", "my_report"),
            ("OMD Italy/Spain", "omd_italy_spain"),
            ("  spaced  ", "spaced"),
            ("a/b c-d", "a_b_c_d"),
        ],
    )
    def test_slugify(self, raw: str, expected: str) -> None:
        """`slugify` is lowercase, underscore-separated, and safe."""
        assert _export_utils.slugify(raw) == expected

    def test_normalize_file_format_rejects_unknown(self) -> None:
        """Unknown file formats are rejected."""
        with pytest.raises(ValueError, match="Unsupported file format"):
            _export_utils.normalize_file_format("parquet", "csv")

    def test_normalize_file_format_falls_back_to_default(self) -> None:
        """A `None` report-level format falls back to the default."""
        assert _export_utils.normalize_file_format(None, "csv.gz") == "csv.gz"

    def test_build_payload_csv(self) -> None:
        """CSV payload is utf-8 encoded with no index column."""
        payload, ext = _export_utils.build_payload(
            pd.DataFrame({"a": [1]}), "csv"
        )
        assert ext == "csv"
        assert payload == b"a\n1\n"

    def test_build_payload_gzip_csv_roundtrip(self) -> None:
        """The gzip-CSV payload decodes back to the original CSV."""
        payload, ext = _export_utils.build_payload(
            pd.DataFrame({"a": [1, 2]}), "csv.gz"
        )
        assert ext == "csv.gz"
        assert gzip.decompress(payload) == b"a\n1\n2\n"

    def test_resolve_env_indirection_literal(self) -> None:
        """A literal value is returned unchanged."""
        assert _export_utils.resolve_env_indirection("plain") == "plain"

    def test_resolve_env_indirection_env(self) -> None:
        """An ``env:`` value resolves to a `dg.EnvVar`."""
        resolved = _export_utils.resolve_env_indirection("env:FOO")
        assert isinstance(resolved, dg.EnvVar)

    def test_stream_query_to_file_csv_appends_chunks(
        self, tmp_path: Any
    ) -> None:
        """Streaming yields a header once and concatenated chunk rows."""
        path = str(tmp_path / "out.csv")
        with _patch_read_sql(
            [pd.DataFrame({"a": [1, 2]}), pd.DataFrame({"a": [3]})]
        ):
            rows, cols = _export_utils.stream_query_to_file(
                connection=mock.MagicMock(),
                query="select 1",
                file_format="csv",
                chunk_size=2,
                path=path,
            )
        with open(path, "rb") as handle:
            assert handle.read() == b"a\n1\n2\n3\n"
        assert (rows, cols) == (3, 1)

    def test_stream_query_to_file_gzip(self, tmp_path: Any) -> None:
        """Streaming gzip writes a valid gzip-CSV file."""
        path = str(tmp_path / "out.csv.gz")
        with _patch_read_sql([pd.DataFrame({"a": [1]})]):
            rows, cols = _export_utils.stream_query_to_file(
                connection=mock.MagicMock(),
                query="select 1",
                file_format="csv.gz",
                chunk_size=10,
                path=path,
            )
        with gzip.open(path, "rb") as handle:
            assert handle.read() == b"a\n1\n"
        assert (rows, cols) == (1, 1)

    def test_temporary_export_path_cleans_up(self) -> None:
        """The temp-path context manager removes the file on exit."""
        with _export_utils.temporary_export_path("csv") as path:
            assert os.path.exists(path)
            captured = path
        assert not os.path.exists(captured)

    def test_build_copy_into_sql_csv_gz_single(self) -> None:
        """COPY INTO SQL contains the expected stage, format, and options."""
        sql = _export_utils.build_copy_into_sql(
            query="SELECT 1",
            stage="@db.schema.stg",
            path_prefix="exports/foo/file_x.csv.gz",
            file_format="csv.gz",
            single_file=True,
        )
        assert "COPY INTO @db.schema.stg/exports/foo/file_x.csv.gz" in sql
        assert "COMPRESSION = GZIP" in sql
        assert "SINGLE = TRUE" in sql
        assert "HEADER = TRUE" in sql

    def test_build_copy_into_sql_rejects_xlsx(self) -> None:
        """COPY INTO mode rejects xlsx."""
        with pytest.raises(ValueError, match="COPY INTO mode supports only"):
            _export_utils.build_copy_into_sql(
                query="SELECT 1",
                stage="@s.p.stg",
                path_prefix="x",
                file_format="xlsx",
                single_file=True,
            )
