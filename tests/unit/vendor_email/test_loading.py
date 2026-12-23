"""Tests replacing one delivery's or one day's rows. `_replacing.Table`
runs the rendered SQL as Snowflake would, so rows are checked."""

import pathlib
from typing import Any, Final, Optional
from unittest import mock

import pandas as pd
import pytest

import dagster
from sharkninja.common import constants
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.third_party_logistics.assets import _sftp_family
from sharkninja.vendor_email import (
    _feeds,
    _loading,
    _parsing,
    _snowflake,
    _storage,
    catalog,
)
from tests.unit.third_party_logistics import _replacing
from tests.unit.vendor_email import _helpers

_FEED: Final = _helpers.feed()
_DAY: Final = "2026-10-07"


class TestReplace:
    """Tests that every load is idempotent by construction."""

    def test_a_delivery_scope_names_its_received_date(self) -> None:
        """The attachment key is a hash, so only the date lets the DELETE
        prune instead of scanning the table."""
        delivery = _helpers.delivery()
        assert _loading.delivery_scope(delivery) == [
            "_feed_id IN ('acme_pickslip')",
            "_received_date IN ('2026-10-07')",
            "_source IN ('dagster')",
            f"_attachment_key IN ('{delivery.key}')",
        ]

    def test_a_rerun_of_one_delivery_leaves_its_rows_once(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A retried or re-requested run cannot double a delivery."""
        table = _replacing.Table([])
        delivery = _helpers.delivery()
        scope = _loading.delivery_scope(delivery)
        _load(table, scope, [_stage(table, tmp_path, delivery, ["a", "b"])])
        metadata = _load(
            table, scope, [_stage(table, tmp_path, delivery, ["a", "b"])]
        )
        assert len(table.rows) == 2
        assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (2, 2)

    def test_a_day_replay_equals_the_deliveries_it_replays(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Replaying a day from S3 rebuilds exactly what loaded."""
        table = _replacing.Table([])
        first = _helpers.delivery()
        second = _helpers.delivery(
            message_id="msg-2", key=_storage.delivery_key("msg-2", "att-1")
        )
        first_file = _stage(table, tmp_path, first, ["a", "b"])
        second_file = _stage(table, tmp_path, second, ["c"])
        _load(table, _loading.delivery_scope(first), [first_file])
        _load(table, _loading.delivery_scope(second), [second_file])
        before = _rows(table)
        metadata = _load(
            table,
            _loading.day_scope(_FEED, _DAY, [first.key, second.key]),
            [first_file, second_file],
        )
        assert _rows(table) == before
        assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (3, 3)

    def test_a_day_replay_keeps_the_rows_of_deliveries_it_skips(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A delivery that a replay could not stage keeps its earlier rows.
        Every other delivery's rows are replaced once."""
        table = _replacing.Table([])
        first = _helpers.delivery()
        skipped = _helpers.delivery(
            message_id="msg-2", key=_storage.delivery_key("msg-2", "att-1")
        )
        first_file = _stage(table, tmp_path, first, ["a", "b"])
        _load(table, _loading.delivery_scope(first), [first_file])
        _load(
            table,
            _loading.delivery_scope(skipped),
            [_stage(table, tmp_path, skipped, ["c"])],
        )
        scope = _loading.day_scope(_FEED, _DAY, [first.key])
        assert scope[-1] == f"_attachment_key IN ('{first.key}')"
        metadata = _load(table, scope, [first_file])
        assert sorted(str(row["pickslip"]) for row in table.rows) == [
            "a",
            "b",
            "c",
        ]
        assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (2, 2)

    def test_a_day_replay_leaves_rows_of_keys_it_did_not_list(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A delivery that loads after the replay listed S3 keeps its rows,
        so its LOADED manifest row stays true."""
        table = _replacing.Table([])
        listed = _helpers.delivery()
        late = _helpers.delivery(
            message_id="msg-3", key=_storage.delivery_key("msg-3", "att-1")
        )
        listed_file = _stage(table, tmp_path, listed, ["a", "b"])
        _load(table, _loading.delivery_scope(listed), [listed_file])
        replay_scope = _loading.day_scope(_FEED, _DAY, [listed.key])
        _load(
            table,
            _loading.delivery_scope(late),
            [_stage(table, tmp_path, late, ["z"])],
        )
        metadata = _load(table, replay_scope, [listed_file])
        assert sorted(str(row["pickslip"]) for row in table.rows) == [
            "a",
            "b",
            "z",
        ]
        assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (2, 2)

    def test_a_day_replay_keeps_backfilled_and_other_feeds_rows(
        self, tmp_path: pathlib.Path
    ) -> None:
        """Fivetran history and other feeds are outside the scope."""
        kept = [
            {
                "_feed_id": "acme_pickslip",
                "_received_date": _DAY,
                "_source": "fivetran",
                "_attachment_key": "ft:1",
                "pickslip": "old",
            },
            {
                "_feed_id": "other_feed",
                "_received_date": _DAY,
                "_source": "dagster",
                "_attachment_key": "k9",
                "pickslip": "other",
            },
        ]
        table = _replacing.Table([dict(row) for row in kept])
        delivery = _helpers.delivery()
        _load(
            table,
            _loading.day_scope(_FEED, _DAY, [delivery.key]),
            [_stage(table, tmp_path, delivery, ["a"])],
        )
        assert [row["pickslip"] for row in table.rows] == ["old", "other", "a"]

    def test_a_failed_copy_rolls_back(self, tmp_path: pathlib.Path) -> None:
        """A failed load leaves the previous rows, never half a replace."""
        table = _replacing.Table([])
        delivery = _helpers.delivery()
        scope = _loading.delivery_scope(delivery)
        _load(table, scope, [_stage(table, tmp_path, delivery, ["a"])])
        before = list(table.rows)
        table.fail = True
        with pytest.raises(RuntimeError, match="COPY failed"):
            _load(table, scope, [_stage(table, tmp_path, delivery, ["b"])])
        assert table.rows == before

    def test_a_copy_short_of_the_parsed_rows_rolls_back(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A COPY short of the parsed rows does not commit. Otherwise the
        delivery would be LOADED with its rows gone."""
        table = _replacing.Table([])
        delivery = _helpers.delivery()
        scope = _loading.delivery_scope(delivery)
        _load(table, scope, [_stage(table, tmp_path, delivery, ["a"])])
        before = list(table.rows)
        with pytest.raises(dagster.Failure, match="loaded 2 row") as raised:
            _load(
                table,
                scope,
                [_stage(table, tmp_path, delivery, ["b", "c"])],
                parsed_rows=3,
            )
        assert not raised.value.allow_retries
        assert table.rows == before

    def test_an_empty_rerun_clears_the_rows_of_the_delivery(
        self, tmp_path: pathlib.Path
    ) -> None:
        """A delivery that now parses to no rows deletes its old rows."""
        table = _replacing.Table([])
        delivery = _helpers.delivery()
        scope = _loading.delivery_scope(delivery)
        _load(table, scope, [_stage(table, tmp_path, delivery, ["a", "b"])])
        metadata = _load(table, scope, [], parsed_rows=0)
        assert not table.rows
        assert (metadata["rows_deleted"], metadata["rows_loaded"]) == (2, 0)

    def test_hostile_file_name_is_stored_verbatim(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The escaped literal round-trips exactly."""
        name = "O'Brien & Co\\(1)&14082026&060051777.xls"
        table = _replacing.Table([])
        delivery = _helpers.delivery(attachment_name=name)
        _load(
            table,
            _loading.delivery_scope(delivery),
            [_stage(table, tmp_path, delivery, ["a"])],
        )
        assert table.rows[0][_feeds.FILE_NAME_COLUMN] == name
        assert table.rows[0]["_attachment_name"] == name

    def test_metadata_names_objects_in_the_dagster_bucket(
        self, tmp_path: pathlib.Path
    ) -> None:
        """The metadata names the objects in the Dagster bucket."""
        table = _replacing.Table([])
        delivery = _helpers.delivery()
        metadata = _load(
            table,
            _loading.delivery_scope(delivery),
            [_stage(table, tmp_path, delivery, ["a"])],
        )
        (uri,) = metadata["s3_objects"].data
        assert uri.startswith(f"s3://{constants.NEW_AWS_BUCKET}/")


class TestClient:
    """Tests the one override of the shared client."""

    def test_the_stage_reads_the_dagster_bucket(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The stage reads the Dagster bucket, not the legacy one, where a
        COPY would load nothing. The DDL is the feed record's."""
        monkeypatch.setattr(catalog, "FEEDS", (_FEED,))
        connection = mock.MagicMock()
        client = _snowflake.Client(
            mock.MagicMock(),
            mock.MagicMock(),
            _FEED.data_set_def,
            connection,
        )
        with (
            mock.patch.object(
                sn_snowflake.BaseClient, "create_and_set_schema"
            ),
            mock.patch.object(
                sn_snowflake.BaseClient, "_create_or_replace_stage"
            ) as stage,
            mock.patch.object(
                sn_snowflake.BaseClient,
                "_get_aws_credentials",
                return_value=("key", "secret"),
            ),
            mock.patch.object(
                sn_snowflake.BaseClient, "create_stage"
            ) as legacy,
            mock.patch.object(
                sn_snowflake.BaseClient, "_execute_common_script"
            ),
            mock.patch.object(sn_snowflake.Client, "_tag_table"),
        ):
            client.create_table_declare_schema()
        stage.assert_called_once_with(
            bucket=constants.NEW_AWS_BUCKET,
            s3_prefix=str(_FEED.data_set_def.path),
            stage_name="acme_pickslip",
            credentials=("key", "secret"),
        )
        legacy.assert_not_called()
        connection.execute_string.assert_called_once_with(
            _feeds.create_table_sql(_FEED)
        )


class TestOneBucket:
    """Tests that the stage the COPY reads, the objects and every URI
    logged take their bucket from one place, the client's."""

    def test_every_use_follows_the_clients_bucket(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The stage, the uploads and every logged URI use `Client.bucket`."""
        monkeypatch.setattr(_snowflake.Client, "bucket", "elsewhere")
        monkeypatch.setattr(catalog, "FEEDS", (_FEED,))
        client = _snowflake.Client(
            mock.MagicMock(),
            mock.MagicMock(),
            _FEED.data_set_def,
            mock.MagicMock(),
        )
        with (
            mock.patch.object(
                sn_snowflake.BaseClient, "create_and_set_schema"
            ),
            mock.patch.object(
                sn_snowflake.BaseClient, "_create_or_replace_stage"
            ) as stage,
            mock.patch.object(
                sn_snowflake.BaseClient,
                "_get_aws_credentials",
                return_value=("key", "secret"),
            ),
            mock.patch.object(
                sn_snowflake.BaseClient, "_execute_common_script"
            ),
            mock.patch.object(sn_snowflake.Client, "_tag_table"),
        ):
            client.create_table_declare_schema()
        assert stage.call_args.kwargs["bucket"] == "elsewhere"
        table = _replacing.Table([])
        delivery = _helpers.delivery()
        file = _stage(table, tmp_path, delivery, ["a"])
        (uri,) = _load(table, _loading.delivery_scope(delivery), [file])[
            "s3_objects"
        ].data
        assert uri == f"s3://elsewhere/{file.object_def.path}"
        assert _storage.s3_uri(file.object_def) == uri
        resource = mock.MagicMock()
        _storage.upload(resource, file.object_def, file.gzipped)
        assert (
            resource.get_client.return_value.upload_file.call_args.args[1]
            == "elsewhere"
        )


class TestWriteParsed:
    """Tests the CSV the COPY reads."""

    def test_the_header_carries_every_metadata_column(
        self, tmp_path: pathlib.Path
    ) -> None:
        """`copy_fields` NULLs a column the CSV lacks without failing."""
        delivery = _helpers.delivery()
        frame = pd.DataFrame(
            {"pickslip": ["a"], "units": ["1"], "_row_number": [1]}
        )
        parsed = _parsing.Parsed(delivery.file_name, "data", frame, (), (), {})
        gzipped = _loading.write_parsed(parsed, delivery, tmp_path / "p.csv")
        assert set(_feeds.METADATA_COLUMNS) <= set(
            _sftp_family.csv_header(gzipped)
        )

    def test_only_the_gzip_is_kept(self, tmp_path: pathlib.Path) -> None:
        """A day replay holds every gzip until the load, not the CSV too."""
        delivery = _helpers.delivery()
        frame = pd.DataFrame(
            {"pickslip": ["a"], "units": ["1"], "_row_number": [1]}
        )
        parsed = _parsing.Parsed(delivery.file_name, "data", frame, (), (), {})
        gzipped = _loading.write_parsed(parsed, delivery, tmp_path / "p.csv")
        assert [path.name for path in tmp_path.iterdir()] == [gzipped.name]


class TestSql:
    """Tests the scripts the domain's loader executes."""

    @pytest.mark.parametrize(
        "script",
        [
            "delete_partition_rows",
            "copy_partition_file",
            "commit_partition_rows",
            "select_current_schema",
        ],
    )
    def test_sql_copies_match_third_party_logistics(self, script: str) -> None:
        """Each domain reads its own SQL directory, so the statements are
        copies. Their comments can differ. Their statements must not."""
        here = pathlib.Path(_loading.__file__).parent / "sql"
        there = pathlib.Path(_sftp_family.__file__).parent.parent / "sql"

        def statements(path: pathlib.Path) -> list[str]:
            return [
                line
                for line in path.read_text(encoding="utf-8").splitlines()
                if not line.startswith("--")
            ]

        assert statements(here / f"{script}.sql") == statements(
            there / f"{script}.sql"
        )


def _stage(
    table: _replacing.Table,
    tmp_path: pathlib.Path,
    delivery: _storage.Delivery,
    values: list[str],
) -> _sftp_family.ReplacingFile:
    """One delivery's parsed file, written, gzipped and 'uploaded'."""
    frame = pd.DataFrame(
        {
            "pickslip": values,
            "units": ["1"] * len(values),
            "_row_number": range(1, len(values) + 1),
        }
    )
    parsed = _parsing.Parsed(delivery.file_name, "data", frame, (), (), {})
    gzipped = _loading.write_parsed(
        parsed, delivery, tmp_path / f"{delivery.key}-{len(table.objects)}.csv"
    )
    object_def = _storage.parsed_object(
        _FEED.data_set_def, delivery, 0, parsed.file_name
    )
    table.objects[str(object_def.path)] = gzipped
    return _sftp_family.ReplacingFile(object_def, parsed.file_name, gzipped)


def _load(
    table: _replacing.Table,
    scope: list[str],
    files: list[_sftp_family.ReplacingFile],
    parsed_rows: Optional[int] = None,
) -> dict[str, Any]:
    """One replace against the stand-in table, and its metadata. Every
    load first bounds its lock wait, and a success ends with COMMIT."""
    client = mock.MagicMock()
    client.execute_domain_script.side_effect = lambda script, fields=None: (
        []
        if script == _loading.LOCK_TIMEOUT_SCRIPT
        else table.execute(script, fields)
    )
    connection = mock.MagicMock()
    connection.rollback.side_effect = table.rollback
    if parsed_rows is None:
        parsed_rows = sum(len(pd.read_csv(file.gzipped)) for file in files)
    with dagster.build_asset_context(partition_key=_DAY) as context:
        result = _loading.load(
            _sftp_family.TableLoad(context, client, connection, None, None),
            _FEED,
            scope,
            files,
            parsed_rows,
        )
    assert client.mock_calls[0] == mock.call.execute_domain_script(
        _loading.LOCK_TIMEOUT_SCRIPT
    )
    scripts = [
        call.args[0] for call in client.execute_domain_script.mock_calls
    ]
    assert scripts[-1] == _sftp_family.COMMIT_SCRIPT
    return dict(result.metadata or {})


def _rows(table: _replacing.Table) -> list[tuple[Any, ...]]:
    """The table's rows without the load time, in a stable order."""
    return sorted(
        tuple(sorted((k, v) for k, v in row.items() if k != "_loaded_at"))
        for row in table.rows
    )
