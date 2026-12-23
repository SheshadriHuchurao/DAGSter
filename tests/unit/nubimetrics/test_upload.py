"""Unit tests for sharkninja.nubimetrics.assets._upload.

The canonical JSON-records-to-S3 uploader shared by the API modules.
"""

import json
import pathlib
import time
from typing import Any, Iterator
from unittest import mock

import pytest

from sharkninja.common import constants
from sharkninja.nubimetrics.assets import _upload


def _s3_resource() -> tuple[mock.MagicMock, mock.MagicMock]:
    """A mocked S3Resource and the client it hands out.

    Both payload shapes go through utils.upload_to_s3 / upload_file_to_s3, and
    those call upload_fileobj / upload_file on the client, so assertions read
    those rather than put_object.
    """
    resource = mock.MagicMock()
    client = mock.MagicMock()
    resource.get_client.return_value = client
    return resource, client


def _uploaded_body(client: mock.MagicMock) -> bytes:
    """The bytes handed to upload_fileobj."""
    return client.upload_fileobj.call_args[0][0].read()


def _uploaded_target(client: mock.MagicMock) -> tuple[str, str]:
    """The bucket and key handed to upload_fileobj."""
    args = client.upload_fileobj.call_args[0]
    return args[1], args[2]


class TestRunScopedRelativePath:
    """The per-run key that keeps an append-only COPY idempotent."""

    def test_contains_the_run_id_and_file_name(self) -> None:
        """Both parts are present, so a path identifies its run."""
        path = _upload.run_scoped_relative_path("run-abc", "data.json")
        assert "run-abc" in path
        assert path.endswith("/data.json")

    def test_has_no_colons(self) -> None:
        """Colons are awkward in S3 keys."""
        assert ":" not in _upload.run_scoped_relative_path("r", "f.json")

    def test_differs_between_runs(self) -> None:
        """Two runs must not write the same key."""
        first = _upload.run_scoped_relative_path("run-1", "f.json")
        second = _upload.run_scoped_relative_path("run-2", "f.json")
        assert first != second


class TestUploadJsonArray:
    """The whole-list shape, for payloads known to be small."""

    def test_uploads_one_json_array(self) -> None:
        """The body is a single array the file format can strip."""
        resource, client = _s3_resource()
        records = [{"a": 1}, {"a": 2}]
        count = _upload.upload_json_array(
            resource, "bucket", "key.json", records
        )
        assert count == 2
        assert json.loads(_uploaded_body(client)) == records

    def test_passes_bucket_and_key(self) -> None:
        """The destination reaches boto3 unchanged."""
        resource, client = _s3_resource()
        _upload.upload_json_array(resource, "my-bucket", "a/b.json", [])
        assert _uploaded_target(client) == ("my-bucket", "a/b.json")

    def test_empty_list_uploads_an_empty_array(self) -> None:
        """A run with nothing to stage still writes a loadable file."""
        resource, client = _s3_resource()
        assert _upload.upload_json_array(resource, "b", "k", []) == 0
        assert json.loads(_uploaded_body(client)) == []


class TestUploadNdjson:
    """The streaming shape, for vendor-sized payloads."""

    @staticmethod
    def _capture(client: mock.MagicMock) -> list[bytes]:
        """The staged file's bytes, read while upload_file is being called.

        Read during the call, not after: the streaming path goes through
        utils.upload_file_to_s3, which takes a path, and the production code
        deletes the temporary file as soon as the upload returns.
        """
        captured: list[bytes] = []

        def side_effect(path: str, _bucket: str, _key: str) -> None:
            captured.append(pathlib.Path(path).read_bytes())

        client.upload_file.side_effect = side_effect
        return captured

    def test_writes_one_json_object_per_line(self) -> None:
        """Newline-delimited, which the JSON file format reads as rows."""
        resource, client = _s3_resource()
        captured = self._capture(client)
        count = _upload.upload_ndjson(
            resource, "bucket", "key.json", [{"a": 1}, {"a": 2}]
        )
        assert count == 2
        lines = captured[0].decode("utf-8").strip().split("\n")
        assert [json.loads(line) for line in lines] == [{"a": 1}, {"a": 2}]

    def test_uses_the_shared_file_uploader(self) -> None:
        """utils.upload_file_to_s3, which multiparts a large file."""
        resource, client = _s3_resource()
        _upload.upload_ndjson(resource, "b", "k", [{"a": 1}])
        client.upload_file.assert_called_once()
        client.put_object.assert_not_called()

    def test_passes_bucket_and_key(self) -> None:
        """The destination reaches boto3 unchanged."""
        resource, client = _s3_resource()
        _upload.upload_ndjson(resource, "my-bucket", "a/b.json", [{"a": 1}])
        _path, bucket, key = client.upload_file.call_args[0]
        assert bucket == "my-bucket"
        assert key == "a/b.json"

    def test_consumes_a_generator_lazily(self) -> None:
        """The records must never all exist at once.

        The generator records how many items are live simultaneously; a
        streaming consumer never holds more than one.
        """
        resource, _client = _s3_resource()
        produced: list[int] = []
        produced_at_each_write: list[int] = []

        def records() -> Iterator[dict[str, Any]]:
            for index in range(50):
                produced.append(index)
                yield {"index": index}

        # The serializer is the only seam that shows WHEN each record is
        # written. Narrow disable rather than file-wide, per the repo's
        # accepted exception for protected access in tests.
        real_dump = _upload._dump  # pylint: disable=protected-access

        def counting_dump(record: dict[str, Any]) -> str:
            # How many records the source had produced by the time this one was
            # serialized. Under lazy consumption that is the record's own
            # ordinal; under list(records) every write sees all 50.
            produced_at_each_write.append(len(produced))
            return real_dump(record)

        with mock.patch.object(_upload, "_dump", counting_dump):
            count = _upload.upload_ndjson(resource, "b", "k", records())

        assert count == 50
        # The teeth: an eager consumer gives [50, 50, ...]. Counting how many
        # records are alive at once cannot detect that, because a generator
        # whose value is retained by list() still resumes past its yield.
        assert produced_at_each_write == list(range(1, 51))

    def test_empty_iterable_uploads_an_empty_file(self) -> None:
        """A run with nothing to stage still writes a loadable file."""
        resource, client = _s3_resource()
        captured = self._capture(client)
        assert _upload.upload_ndjson(resource, "b", "k", []) == 0
        assert captured[0] == b""

    def test_temp_file_is_removed_after_a_successful_upload(
        self, tmp_path: Any, monkeypatch: Any
    ) -> None:
        """No temporary file is left behind on the run's disk."""
        monkeypatch.setattr(_upload.tempfile, "tempdir", str(tmp_path))
        resource, _client = _s3_resource()
        _upload.upload_ndjson(resource, "b", "k", [{"a": 1}])
        assert not list(tmp_path.iterdir())

    def test_temp_file_is_removed_when_the_upload_fails(
        self, tmp_path: Any, monkeypatch: Any
    ) -> None:
        """A failed upload must not leak the file either."""
        monkeypatch.setattr(_upload.tempfile, "tempdir", str(tmp_path))
        resource, client = _s3_resource()
        client.upload_file.side_effect = RuntimeError("s3 is down")
        with pytest.raises(RuntimeError, match="s3 is down"):
            _upload.upload_ndjson(resource, "b", "k", [{"a": 1}])
        assert not list(tmp_path.iterdir())

    def test_temp_file_is_removed_when_the_source_iterable_raises(
        self, tmp_path: Any, monkeypatch: Any
    ) -> None:
        """The path that actually fires in production today.

        An earlier version opened the temp file in a `with` block that sat
        outside the try/finally, so an exception raised by `records` part-way
        through iteration propagated without ever reaching the unlink. That is
        not a rare case: while a vendor rejects the fetch, the generator raises
        on every scheduled run, so every run leaked a file.
        """
        monkeypatch.setattr(_upload.tempfile, "tempdir", str(tmp_path))
        resource, client = _s3_resource()

        def records() -> Iterator[dict[str, Any]]:
            yield {"a": 1}
            raise RuntimeError("403 Forbidden from the vendor")

        with pytest.raises(RuntimeError, match="403 Forbidden"):
            _upload.upload_ndjson(resource, "b", "k", records())
        assert not list(tmp_path.iterdir())
        client.upload_file.assert_not_called()

    def test_temp_file_is_removed_when_the_first_record_raises(
        self, tmp_path: Any, monkeypatch: Any
    ) -> None:
        """Even a generator that raises before yielding anything."""
        monkeypatch.setattr(_upload.tempfile, "tempdir", str(tmp_path))
        resource, _client = _s3_resource()

        def records() -> Iterator[dict[str, Any]]:
            """A generator that raises before it yields anything.

            The yield sits after the raise so this is still a generator
            function; `yield from ()` keeps it reachable for the linter.
            """
            yield from ()
            raise RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            _upload.upload_ndjson(resource, "b", "k", records())
        assert not list(tmp_path.iterdir())


class TestScopeSeparatesCallersInOneRun:
    """Several assets in ONE run must not compute the same key.

    A Dagster run id is shared by every asset in that run and the timestamp has
    one-second resolution, so without a scope two assets staging the same file
    name overwrite each other. This was live: the nubimetrics module puts all
    five markets in one job, and all five computed the identical categories key
    - four snapshots silently lost, and each market's COPY loading whichever
    file won.
    """

    def test_scope_appears_in_the_path(self) -> None:
        """The scope leads the path, so S3 groups by it."""
        path = _upload.run_scoped_relative_path("run-1", "f.json", scope="MLA")
        assert path.startswith("MLA/")
        assert path.endswith("/f.json")

    def test_different_scopes_differ_within_one_run(self) -> None:
        """The case that was broken: same run id, same file name."""
        paths = {
            _upload.run_scoped_relative_path("run-1", "f.json", scope=site)
            for site in ("MLA", "MLB", "MLC", "MCO", "MLM")
        }
        assert len(paths) == 5

    def test_no_scope_omits_the_leading_segment(self) -> None:
        """Callers with one asset per file name per run need no scope."""
        assert _upload.run_scoped_relative_path("run-1", "f.json") == (
            "run-1/f.json"
        )

    def test_scope_still_varies_by_run(self) -> None:
        """Scoping must not cost the per-run uniqueness the COPY relies on."""
        first = _upload.run_scoped_relative_path(
            "run-1", "f.json", scope="MLA"
        )
        second = _upload.run_scoped_relative_path(
            "run-2", "f.json", scope="MLA"
        )
        assert first != second


class TestNonFiniteFloats:
    """NaN and Infinity must not reach the file as bare literals.

    json.loads accepts the non-standard NaN/Infinity tokens and json.dumps
    re-emits them, so a vendor sending double.NaN for one field would write
    invalid JSON. Snowflake rejects it, and with ON_ERROR='ABORT_STATEMENT'
    the whole market-month fails to load - every retry identically.
    """

    @staticmethod
    def _captured(client: mock.MagicMock) -> list[bytes]:
        """The staged bytes, whichever upload path wrote them.

        The streaming path goes through utils.upload_file_to_s3 (a path) and
        the array path through utils.upload_to_s3 (a file object), so both are
        wired up here and read while the call is in flight - the temporary file
        is deleted as soon as the upload returns.
        """
        captured: list[bytes] = []

        def from_path(path: str, _bucket: str, _key: str) -> None:
            captured.append(pathlib.Path(path).read_bytes())

        def from_fileobj(body: Any, _bucket: str, _key: str) -> None:
            captured.append(body.read())

        client.upload_file.side_effect = from_path
        client.upload_fileobj.side_effect = from_fileobj
        return captured

    def test_the_round_trip_that_breaks_it(self) -> None:
        """Documents the exact behaviour being defended against."""
        assert json.dumps(json.loads('{"a": NaN}')) == '{"a": NaN}'

    def test_nan_becomes_null_in_ndjson(self) -> None:
        """Valid JSON out, whatever came in."""
        resource, client = _s3_resource()
        captured = self._captured(client)
        _upload.upload_ndjson(resource, "b", "k", [{"price": float("nan")}])
        line = captured[0].decode("utf-8").strip()
        assert json.loads(line) == {"price": None}

    def test_infinity_becomes_null(self) -> None:
        """Both signs of infinity are non-finite."""
        resource, client = _s3_resource()
        captured = self._captured(client)
        _upload.upload_ndjson(
            resource,
            "b",
            "k",
            [{"a": float("inf")}, {"a": float("-inf")}],
        )
        lines = captured[0].decode("utf-8").strip().split("\n")
        assert [json.loads(line) for line in lines] == [
            {"a": None},
            {"a": None},
        ]

    def test_nested_non_finite_is_coerced(self) -> None:
        """The period array is nested, and its metrics are all doubles."""
        resource, client = _s3_resource()
        captured = self._captured(client)
        _upload.upload_ndjson(
            resource,
            "b",
            "k",
            [{"period": [{"salesUsd": float("nan")}, {"salesUsd": 1.5}]}],
        )
        record = json.loads(captured[0].decode("utf-8").strip())
        assert record["period"] == [{"salesUsd": None}, {"salesUsd": 1.5}]

    def test_finite_precision_is_untouched(self) -> None:
        """The vendor sends 15 significant decimals; none may be lost."""
        resource, client = _s3_resource()
        captured = self._captured(client)
        _upload.upload_ndjson(resource, "b", "k", [{"a": 10.917480037361383}])
        record = json.loads(captured[0].decode("utf-8").strip())
        assert record["a"] == 10.917480037361383

    def test_json_array_upload_is_also_guarded(self) -> None:
        """The categories path uses the array shape, not NDJSON."""
        resource, client = _s3_resource()
        _upload.upload_json_array(
            resource, "b", "k", [{"a": float("nan")}, {"a": 2}]
        )
        body = _uploaded_body(client)
        assert json.loads(body) == [{"a": None}, {"a": 2}]


class TestEnvScopedPrefix:
    """S3 prefixes carry the deployment environment, as everywhere else here.

    Applied to the prefix rather than the stage-relative path so the Snowflake
    stage is scoped too - a dev or branch stage then cannot see production
    files at all.
    """

    def test_the_environment_leads(self) -> None:
        """Matches the repo-wide pattern."""
        scoped = _upload.env_scoped_prefix("nubimetrics/categories")
        assert scoped.endswith("/nubimetrics/categories")
        assert not scoped.startswith("nubimetrics/")

    def test_the_relative_path_carries_no_environment(self) -> None:
        """It sits under the stage, so an env segment there would be below it."""
        path = _upload.run_scoped_relative_path("r", "f.json", scope="MLA")
        assert path.startswith("MLA/")


class TestStagingWrappers:
    """The asset-facing wrappers, which nothing covered before.

    They pick the shared bucket, compose the run-scoped key from the
    destination, delegate to the matching upload, attach the standard output
    metadata and return the STAGE-RELATIVE path - not the full key, because the
    Snowflake stage is created over the prefix and a COPY names the file
    relative to it. Passing the key back instead would double the prefix.
    """

    @staticmethod
    def _context() -> mock.MagicMock:
        """A Dagster context with a fixed run id."""
        context = mock.MagicMock()
        context.run_id = "run-abc"
        return context

    @staticmethod
    def _destination(resource: mock.MagicMock) -> _upload.Destination:
        """A destination naming a market scope."""
        return _upload.Destination(
            s3_resource=resource,
            s3_prefix="nubimetrics/categories",
            file_name="categories.json",
            scope="MLA",
        )

    def test_json_array_returns_the_relative_path_not_the_key(self) -> None:
        """The prefix must not appear in the returned path."""
        resource, client = _s3_resource()
        context = self._context()
        path = _upload.stage_json_array(
            context, [{"a": 1}], self._destination(resource)
        )
        assert not path.startswith("nubimetrics/categories")
        assert path.startswith("MLA/")
        assert path.endswith("/categories.json")
        # ...while the object actually written carries the prefix.
        key = _uploaded_target(client)[1]
        assert key == f"nubimetrics/categories/{path}"

    def test_json_array_uses_the_shared_bucket(self) -> None:
        """The bucket comes from common constants, not the caller."""
        resource, client = _s3_resource()
        _upload.stage_json_array(
            self._context(), [{"a": 1}], self._destination(resource)
        )
        assert _uploaded_target(client)[0] == constants.NEW_AWS_BUCKET

    def test_json_array_attaches_metadata(self) -> None:
        """Row count and key are on the materialization, not only in a log."""
        resource, _client = _s3_resource()
        context = self._context()
        _upload.stage_json_array(
            context, [{"a": 1}, {"b": 2}], self._destination(resource)
        )
        metadata = context.add_output_metadata.call_args[0][0]
        assert metadata["record_count"] == 2
        assert metadata["s3_key"].startswith("nubimetrics/categories/MLA/")

    def test_ndjson_returns_the_path_and_the_count(self) -> None:
        """The count is returned, because the caller streamed and cannot know."""
        resource, _client = _s3_resource()
        path, count = _upload.stage_ndjson(
            self._context(),
            iter([{"a": 1}, {"a": 2}, {"a": 3}]),
            self._destination(resource),
        )
        assert count == 3
        assert path.startswith("MLA/")

    def test_ndjson_delegates_to_the_streaming_upload(self) -> None:
        """The shared file uploader, not the array path."""
        resource, client = _s3_resource()
        _upload.stage_ndjson(
            self._context(), iter([{"a": 1}]), self._destination(resource)
        )
        assert client.upload_file.called
        assert not client.put_object.called

    def test_scope_separates_two_callers_in_one_run(self) -> None:
        """The collision this exists to prevent, through the wrapper."""
        resource, _client = _s3_resource()
        context = self._context()
        paths = {
            _upload.stage_json_array(
                context,
                [{"a": 1}],
                _upload.Destination(
                    s3_resource=resource,
                    s3_prefix="nubimetrics/categories",
                    file_name="categories.json",
                    scope=site,
                ),
            )
            for site in ("MLA", "MLB", "MLC", "MCO", "MLM")
        }
        assert len(paths) == 5


class TestKeysAreStableAcrossRetries:
    """A retried attempt must land on the same object.

    The bug this pins: the path used to carry a timestamp, so a retry - which
    keeps the same run id but sees a later clock - computed a path Snowflake's
    load history had never seen. The append-only COPY behind CATEGORIES would
    then load the same snapshot a second time, giving one run two entitlement
    snapshots.
    """

    def test_the_same_run_always_gives_the_same_path(self) -> None:
        """Called twice, as a retry would, with time passing in between."""
        first = _upload.run_scoped_relative_path(
            "run-1", "f.json", scope="MLA"
        )
        time.sleep(1.1)  # longer than the old format's one-second resolution
        second = _upload.run_scoped_relative_path(
            "run-1", "f.json", scope="MLA"
        )
        assert first == second

    def test_no_clock_value_appears_in_the_path(self) -> None:
        """Pins the absence of a timestamp, so one cannot creep back in."""
        path = _upload.run_scoped_relative_path("run-1", "f.json", scope="MLA")
        assert path == "MLA/run-1/f.json"

    def test_a_different_run_still_gets_a_different_path(self) -> None:
        """Per-run uniqueness is what the append-only COPY relies on."""
        assert _upload.run_scoped_relative_path(
            "run-1", "f.json"
        ) != _upload.run_scoped_relative_path("run-2", "f.json")
