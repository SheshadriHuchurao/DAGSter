"""Tests for the FrontRow ingestion asset body, its steps and its checks.

The rendered SQL is asserted in ``test_frontrow_sql``; here the subject is
what the asset does with it -- the order of the steps, which loader a feed
gets, and what the two checks conclude from the numbers that come back.
"""

import datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest

import dagster
from sharkninja.frontrow import _constants as constants
from sharkninja.frontrow.assets import frontrow_ingestion
from tests.unit.frontrow import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_MEDIA = _common.MEDIA
_SALES = _common.SALES
_PRODUCTS = _common.PRODUCTS
_DSP = _common.feed("eu_dsp_asin_perf")
_NA_MEDIA = _common.NA_MEDIA


# --------------------------------------------------------------------------
# the load steps
# --------------------------------------------------------------------------


def test_schema_asset_creates_the_schema_and_the_file_format() -> None:
    """Both are shared, so the ten feeds must not each redo them."""
    client = _common.client()
    frontrow_ingestion._create_schema_and_file_format(client)
    assert client.scripts == ["create_file_format"]
    assert client.calls[0][1] == {
        "file_format_name": constants.FILE_FORMAT_NAME
    }
    assert client.created_schema is True


def test_schema_asset_does_both_steps_on_one_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Eight assets depend on this one, so it has to do the work itself."""
    client = _common.StubClient()
    monkeypatch.setattr(
        frontrow_ingestion, "FrontrowSnowflakeClient", lambda **_: client
    )
    resource = _common.StubSnowflakeResource()
    frontrow_ingestion.frontrow_setup(
        context=dagster.build_asset_context(), snowflake=cast(Any, resource)
    )
    assert resource.connections == 1
    assert client.created_schema is True
    assert client.scripts == ["create_file_format"]


def test_create_tables_builds_target_and_landing() -> None:
    """The landing table needs its own DDL because it carries _run_id."""
    client = _common.client()
    frontrow_ingestion._create_tables(client, _SALES)
    assert client.scripts == ["create_table", "create_landing_table"]
    assert client.calls[0][1]["table_name"] == _SALES.name
    assert client.calls[1][1]["table_name"] == _SALES.landing_table


def test_copy_into_landing_stages_first_and_tags_the_run() -> None:
    """The stage must point at the feed's prefix before COPY reads it."""
    client = _common.client()
    frontrow_ingestion._copy_into_landing(
        client, _MEDIA, cast(Any, object()), "run-9"
    )
    # FrontRow lands in the shared SFTP bucket, not the one
    # DAGSTER_AWS_BUCKET names, so the bucket is passed explicitly.
    assert client.staged == [
        {
            "bucket": constants.BUCKET,
            "s3_prefix": _MEDIA.prefix,
            "stage_name": _MEDIA.stage,
        }
    ]
    assert client.scripts == ["copy_into_landing"]
    mapping = client.calls[0][1]
    assert mapping["run_id"] == "run-9"
    assert mapping["table_name"] == _MEDIA.landing_table
    assert mapping["stage_name"] == _MEDIA.stage


def test_clear_landing_passes_the_run_and_the_retention_window() -> None:
    """Rendered from the mapping the asset really sends, keys included."""
    client = _common.client()
    frontrow_ingestion._clear_landing(client, _SALES, "run-9")
    stem, mapping = client.calls[0]
    assert stem == "clear_landing"
    assert mapping["retention_days"] == str(constants.LANDING_RETENTION_DAYS)
    (statement,) = _common.statements(_common.render(stem, mapping))
    assert statement.startswith(f"DELETE FROM {_SALES.landing_table}")
    assert "_run_id = 'run-9'" in statement
    assert "_loaded_at < dateadd('day', -7, current_timestamp())" in statement


def test_merge_passes_a_null_safe_join_and_total_ordering() -> None:
    """The MERGE must not be able to tie or to miss a NULL key."""
    client = _common.client()
    frontrow_ingestion._merge_into_target(client, _MEDIA)
    mapping = client.calls[0][1]
    assert "equal_null(" in mapping["join_condition"]
    assert mapping["order_by"].endswith("hash(raw_data)")


def test_landing_counts_are_scoped_to_the_run_that_asks() -> None:
    """The run id reaches the SQL, or the snapshot guard measures nothing."""
    client = _common.client(count_landing_keys=[(10, 4, 0, 6)])
    counts = frontrow_ingestion._landing_key_counts(client, _MEDIA, "run-9")
    assert client.calls[0][1]["run_id"] == "run-9"
    assert counts == _common.counts(10, 4, 0, 6)


def test_result_rows_narrow_the_same_way_whatever_the_cursor_yields() -> None:
    """One place resolves the dict-or-tuple union the base client declares."""
    assert frontrow_ingestion._row_values((1, 2, 3)) == (1, 2, 3)
    assert frontrow_ingestion._row_values({"a": 1, "b": 2}) == (1, 2)


_OLDER_VERSION = datetime.datetime(2026, 8, 12, 6, 55)
_NEWER_VERSION = datetime.datetime(2026, 8, 14, 12, 58)


# --------------------------------------------------------------------------
# choosing a loader
# --------------------------------------------------------------------------


def test_snapshot_feed_overwrites_when_the_landed_snapshot_is_newer() -> None:
    """The snapshot the vendor last sent is what the table should hold."""
    client = _common.client(
        snapshot_versions=[(_NEWER_VERSION, _OLDER_VERSION)]
    )
    frontrow_ingestion._load_target(
        client,
        _PRODUCTS,
        _common.context(),
        _common.counts(7056, 7056, 0, 7056),
    )
    assert client.scripts == ["snapshot_versions", "overwrite_target"]
    # Scoped by version, never by run: see the two tests below.
    assert "run_id" not in client.calls[1][1]


def test_snapshot_feed_overwrites_when_the_target_is_empty() -> None:
    """The first load has nothing to compare against and must still run."""
    client = _common.client(snapshot_versions=[(_NEWER_VERSION, None)])
    frontrow_ingestion._load_target(
        client,
        _PRODUCTS,
        _common.context(),
        _common.counts(7056, 7056, 0, 7056),
    )
    assert client.scripts == ["snapshot_versions", "overwrite_target"]


def test_snapshot_feed_leaves_the_target_alone_on_an_empty_batch() -> None:
    """COPY skips an unchanged snapshot, so most runs land nothing.

    Overwriting from an empty landing table would empty the target, which is
    the one way this loader can destroy data.
    """
    client = _common.client(snapshot_versions=[(None, _OLDER_VERSION)])
    frontrow_ingestion._load_target(
        client, _PRODUCTS, _common.context(), _common.counts(0, 0, 0, 0)
    )
    assert client.scripts == ["snapshot_versions"]


def test_snapshot_feed_recovers_a_batch_stranded_by_an_earlier_run() -> None:
    """Rows are in the landing table, but none of them are this run's.

    That is what a run which died between its COPY and its load leaves
    behind, and COPY never offers those files again. Scoping the overwrite to
    this run's rows would ignore the batch until the age prune deleted it, so
    an initial load could leave the target empty indefinitely. The version
    comparison picks it up instead: it is newer than what the target holds.
    """
    client = _common.client(
        snapshot_versions=[(_NEWER_VERSION, _OLDER_VERSION)]
    )
    frontrow_ingestion._load_target(
        client, _PRODUCTS, _common.context(), _common.counts(7056, 7056, 0, 0)
    )
    assert client.scripts == ["snapshot_versions", "overwrite_target"]


def test_snapshot_feed_declines_to_replace_a_newer_snapshot() -> None:
    """Two overlapping runs must not end with the older one winning.

    Run B copies a newer file and overwrites; run A finishes afterwards
    holding the older one. Without the comparison A would replace B's
    snapshot with its own stale copy, and nothing would notice.
    """
    client = _common.client(
        snapshot_versions=[(_OLDER_VERSION, _NEWER_VERSION)]
    )
    frontrow_ingestion._load_target(
        client, _PRODUCTS, _common.context(), _common.counts(7056, 7056, 0, 0)
    )
    assert client.scripts == ["snapshot_versions"]


def test_snapshot_feed_declines_to_reload_the_snapshot_it_already_holds() -> (
    None
):
    """Equal versions are the same file, so there is nothing to do."""
    client = _common.client(
        snapshot_versions=[(_OLDER_VERSION, _OLDER_VERSION)]
    )
    frontrow_ingestion._load_target(
        client, _PRODUCTS, _common.context(), _common.counts(7056, 7056, 0, 0)
    )
    assert client.scripts == ["snapshot_versions"]


def test_a_dated_feed_merges_even_when_nothing_landed() -> None:
    """The MERGE is a no-op on an empty batch, so it needs no guard."""
    client = _common.client()
    frontrow_ingestion._load_target(
        client, _MEDIA, _common.context(), _common.counts(0, 0, 0, 0)
    )
    assert client.scripts == ["merge_into_target", "delete_absent_rows"]


def test_a_dated_feed_merges_a_stranded_batch() -> None:
    """The MERGE takes every landing row, so a dead run's batch is recovered."""
    client = _common.client()
    frontrow_ingestion._load_target(
        client, _MEDIA, _common.context(), _common.counts(500, 500, 0, 0)
    )
    assert client.scripts == ["merge_into_target", "delete_absent_rows"]


# --------------------------------------------------------------------------
# the checks
# --------------------------------------------------------------------------


def test_source_key_check_flags_duplicates_in_the_arriving_batch() -> None:
    """This is the media grain violation surfacing, so it must warn."""
    client = _common.client(count_landing_keys=[(20717, 5814, 0, 20717)])
    counts = frontrow_ingestion._landing_key_counts(client, _MEDIA, "run-9")
    result = frontrow_ingestion._source_key_check(counts)
    assert client.calls[0][1]["table_name"] == _MEDIA.landing_table
    assert result.passed is False
    assert result.severity == dagster.AssetCheckSeverity.WARN
    assert result.metadata["surplus_rows"].value == 20717 - 5814


def test_source_key_check_passes_a_clean_batch() -> None:
    """A batch with one row per key is what a healthy feed looks like."""
    result = frontrow_ingestion._source_key_check(
        _common.counts(2271, 2271, 0, 2271)
    )
    assert result.passed is True
    assert result.metadata["surplus_rows"].value == 0


def test_source_key_check_fails_on_null_keys() -> None:
    """A NULL key means a vendor field vanished -- that must not pass."""
    result = frontrow_ingestion._source_key_check(
        _common.counts(100, 100, 3, 100)
    )
    assert result.passed is False
    assert result.metadata["null_key_rows"].value == 3
    assert result.metadata["surplus_rows"].value == 0


def test_source_key_check_audits_a_stranded_batch_too() -> None:
    """The MERGE consumes rows this run did not copy, so the count must too."""
    result = frontrow_ingestion._source_key_check(
        _common.counts(200, 100, 0, 0)
    )
    assert result.passed is False
    assert result.metadata["rows_copied"].value == 200
    assert result.metadata["rows_copied_this_run"].value == 0


def test_source_key_check_tolerates_an_empty_batch() -> None:
    """Nothing new in the bucket is normal, not a failure."""
    result = frontrow_ingestion._source_key_check(_common.counts(0, 0, 0, 0))
    assert result.passed is True


def test_source_key_check_tolerates_a_null_key_count() -> None:
    """An empty batch must pass, though its count_if aggregate is NULL."""
    result = frontrow_ingestion._source_key_check(
        _common.counts(0, 0, None, 0)
    )
    assert result.passed is True
    assert result.metadata["null_key_rows"].value == 0


@pytest.mark.parametrize(
    ("days_stale", "expected"),
    [(0, True), (3, True), (4, False), (46, False), (None, False)],
)
def test_freshness_check_boundary(
    days_stale: int | None, expected: bool
) -> None:
    """A feed which has stopped ingesting must fail, and fail quickly."""
    result = frontrow_ingestion._freshness_check(
        _common.client(days_since_last_load=[(days_stale,)]), _PRODUCTS, 0
    )
    assert result.passed is expected
    assert result.severity == dagster.AssetCheckSeverity.ERROR


@pytest.mark.parametrize("days_stale", [None, 99])
def test_files_copied_this_run_settle_freshness_on_their_own(
    days_stale: int | None,
) -> None:
    """copy_history reports nothing for a landing table just recreated.

    The migration note in create_landing_table.sql tells an operator to drop
    such a table, and this check blocks -- so reading copy_history alone would
    fail a run which had demonstrably just ingested files.
    """
    result = frontrow_ingestion._freshness_check(
        _common.client(days_since_last_load=[(days_stale,)]), _PRODUCTS, 588
    )
    assert result.passed is True
    assert result.metadata["files_loaded_this_run"].value == 588


def test_freshness_check_covers_the_undated_products_feeds() -> None:
    """The old report_date rule degenerated to 'has any rows' here."""
    client = _common.client(days_since_last_load=[(10,)])
    result = frontrow_ingestion._freshness_check(client, _PRODUCTS, 0)
    assert client.calls[0][0] == "days_since_last_load"
    assert client.calls[0][1]["landing_table_name"] == _PRODUCTS.landing_table
    assert result.passed is False


def test_freshness_check_is_blocking() -> None:
    """A failed check must fail the run, not sit beside a successful one."""
    asset = frontrow_ingestion.build_ingest_asset(_MEDIA)
    spec = next(
        s
        for s in asset.check_specs
        if s.name == frontrow_ingestion._FRESHNESS_CHECK
    )
    assert spec.blocking is True


# --------------------------------------------------------------------------
# the Snowflake client
# --------------------------------------------------------------------------


def test_client_targets_the_frontrow_schema_and_its_own_sql() -> None:
    """The client resolves domain scripts from this module's sql directory."""
    client = _common.snowflake_client()
    assert client._schema_name == constants.FRONTROW_SCHEMA
    assert client._domain_sql_dir == _common.SQL_DIR
    assert client._domain_sql_dir.is_dir()


def test_the_client_reuses_the_shared_stage_builder() -> None:
    """The stage DDL belongs to BaseClient; this domain only picks a bucket."""
    client = _common.snowflake_client()
    recorded: dict[str, str] = {}

    def _record(stem: str, mapping: dict[str, str]) -> None:
        recorded.update({"stem": stem, **mapping})

    client._execute_common_script = _record  # type: ignore[assignment]
    resource = SimpleNamespace(
        aws_access_key_id="key", aws_secret_access_key="secret"
    )
    client.create_stage_from_resource(
        s3_resource=cast(Any, resource),
        bucket=constants.BUCKET,
        s3_prefix=_MEDIA.prefix,
        stage_name=_MEDIA.stage,
    )
    assert recorded["stem"] == "create_or_replace_stage"
    assert recorded["dir_"] == _MEDIA.prefix
    assert recorded["stage_name"] == _MEDIA.stage
    assert recorded["bucket"] == constants.BUCKET


@pytest.mark.parametrize(
    ("key_id", "secret_key", "message"),
    [
        (None, "secret", "AWS credentials must be strings"),
        ("key", None, "AWS credentials must be strings"),
        ("", "secret", "AWS credentials must not be empty"),
    ],
)
def test_stage_creation_rejects_unresolved_credentials(
    key_id: str | None, secret_key: str | None, message: str
) -> None:
    """An EnvVar which never resolved would otherwise reach the SQL as-is."""
    resource = SimpleNamespace(
        aws_access_key_id=key_id, aws_secret_access_key=secret_key
    )
    with pytest.raises(ValueError, match=message):
        _common.snowflake_client().create_stage_from_resource(
            s3_resource=cast(Any, resource),
            bucket=constants.BUCKET,
            s3_prefix=_MEDIA.prefix,
            stage_name=_MEDIA.stage,
        )


# --------------------------------------------------------------------------
# the ingest asset body
# --------------------------------------------------------------------------


def test_ingest_runs_its_steps_in_the_required_order() -> None:
    """The key check must precede the load, which must precede the clear.

    Ordering is the whole correctness argument of this asset: counting after
    the load measures a deduplicated batch, and counting after the clear
    measures an empty table. Neither would fail a test which only exercised
    the helpers in isolation.
    """
    client, _ = _common.materialize(
        _MEDIA,
        copy_into_landing=[("f.parquet", "LOADED", 12, 10)],
        count_landing_keys=[(10, 4, 0, 10)],
        days_since_last_load=[(0,)],
    )
    order = client.scripts
    assert order.index("count_landing_keys") < order.index("merge_into_target")
    assert order.index("merge_into_target") < order.index("clear_landing")
    # The feed establishes the schema and file format itself, so a
    # single-asset selection works on a fresh database without the upstream
    # having run -- deps order steps, they do not pull the upstream in.
    assert client.created_schema is True
    assert order.index("create_file_format") < order.index("copy_into_landing")
    assert order.index("create_landing_table") < order.index(
        "copy_into_landing"
    )


def test_ingest_reports_what_the_copy_actually_loaded() -> None:
    """A run which loads nothing must not look identical to one which does."""
    _, result = _common.materialize(
        _SALES,
        # rows_parsed deliberately differs from rows_loaded, so a parser
        # reading the wrong positional column cannot pass this.
        copy_into_landing=[
            ("a.parquet", "LOADED", 5, 3),
            ("b.parquet", "LOADED", 9, 4),
            ("c.parquet", "LOAD_SKIPPED", 2, 0),
        ],
        count_landing_keys=[(7, 7, 0, 7)],
        days_since_last_load=[(0,)],
    )
    assert result.metadata["files_loaded"] == 2
    assert result.metadata["rows_loaded"] == 7


def test_ingest_survives_a_copy_row_it_cannot_parse() -> None:
    """A file counted as loaded but with an unreadable row count.

    Reporting one fewer row beats failing the whole feed after its COPY has
    committed -- those files are marked loaded and never offered again.
    """
    _, result = _common.materialize(
        _SALES,
        copy_into_landing=[
            ("a.parquet", "LOADED", 5, 3),
            ("b.parquet", "LOADED", 9, None),
        ],
        count_landing_keys=[(3, 3, 0, 3)],
        days_since_last_load=[(0,)],
    )
    assert result.metadata["files_loaded"] == 2
    assert result.metadata["rows_loaded"] == 3


def test_ingest_surfaces_a_duplicate_batch_as_a_warning() -> None:
    """The media grain violation has to reach Dagster, not just the logs."""
    _, result = _common.materialize(
        _MEDIA,
        copy_into_landing=[("f.parquet", "LOADED", 20717, 20717)],
        count_landing_keys=[(20717, 5814, 0, 20717)],
        days_since_last_load=[(0,)],
    )
    key_check = next(
        c
        for c in result.check_results
        if c.check_name == frontrow_ingestion._KEY_UNIQUENESS_CHECK
    )
    assert key_check.passed is False
    assert key_check.metadata["surplus_rows"].value == 20717 - 5814


def test_a_fresh_delivery_of_empty_files_still_counts_as_alive() -> None:
    """FrontRow shipped 13 consecutive empty na_media files; not death."""
    _, result = _common.materialize(
        _NA_MEDIA,
        copy_into_landing=[("empty.parquet", "LOADED", 0, 0)],
        count_landing_keys=[(0, 0, 0, 0)],
        days_since_last_load=[(0,)],
    )
    freshness = next(
        c
        for c in result.check_results
        if c.check_name == frontrow_ingestion._FRESHNESS_CHECK
    )
    assert freshness.passed is True
    assert freshness.metadata["files_loaded_this_run"].value == 1


def test_a_dead_prefix_fails_the_freshness_check() -> None:
    """Nothing copied and nothing recent is the six-week silent failure."""
    _, result = _common.materialize(
        _NA_MEDIA,
        copy_into_landing=[("Copy executed with 0 files processed.",)],
        count_landing_keys=[(0, 0, 0, 0)],
        days_since_last_load=[(99,)],
    )
    freshness = next(
        c
        for c in result.check_results
        if c.check_name == frontrow_ingestion._FRESHNESS_CHECK
    )
    assert freshness.passed is False
    assert freshness.metadata["files_loaded_this_run"].value == 0


def test_a_snapshot_feed_overwrites_instead_of_merging_end_to_end() -> None:
    """The load mode has to survive the asset body, not just the helper."""
    client, _ = _common.materialize(
        _PRODUCTS,
        copy_into_landing=[("full.parquet", "LOADED", 7056, 7056)],
        count_landing_keys=[(7056, 7056, 0, 7056)],
        snapshot_versions=[(_NEWER_VERSION, _OLDER_VERSION)],
        days_since_last_load=[(0,)],
    )
    assert "overwrite_target" in client.scripts
    assert "merge_into_target" not in client.scripts


def test_every_domain_script_is_rendered_by_the_asset_body() -> None:
    """Guards against a script being added with no coverage.

    Derived from what the asset actually ran, not a hand-written list which
    passed as soon as it was edited. A dated feed and a snapshot feed between
    them reach every script this module owns; anything else on disk is
    unreachable, and anything unrenderable raises inside the stub first.
    """
    merged, _ = _common.materialize(
        _MEDIA,
        copy_into_landing=[("f.parquet", "LOADED", 12, 10)],
        count_landing_keys=[(10, 10, 0, 10)],
        days_since_last_load=[(0,)],
    )
    snapshot, _ = _common.materialize(
        _PRODUCTS,
        snapshot_versions=[(_NEWER_VERSION, _OLDER_VERSION)],
        copy_into_landing=[("full.parquet", "LOADED", 7056, 7056)],
        count_landing_keys=[(7056, 7056, 0, 7056)],
        days_since_last_load=[(0,)],
    )
    rendered = set(merged.scripts) | set(snapshot.scripts)
    assert rendered == {path.stem for path in _common.SQL_DIR.glob("*.sql")}


# --------------------------------------------------------------------------
# the delete arm and the strict key check
# --------------------------------------------------------------------------


def test_the_delete_is_scoped_to_the_feed_and_its_merge_key() -> None:
    """Wrong table or wrong join and the delete reaches live rows."""
    client = _common.client(delete_absent_rows=[(9,)])
    frontrow_ingestion._delete_absent_rows(client, _DSP, _common.context())
    stem, mapping = client.calls[0]
    assert stem == "delete_absent_rows"
    assert mapping["table_name"] == _DSP.name
    assert mapping["landing_table_name"] == _DSP.landing_table
    assert mapping["date_column_name"] == constants.REPORT_DATE.name
    assert mapping["join_condition"] == frontrow_ingestion._join_condition(
        _DSP
    )


def test_a_snapshot_feed_never_runs_the_delete() -> None:
    """asin_sku has no report date, so a delete here cannot be limited.

    overwrite_target.sql replaces those tables instead.
    """
    client = _common.client()
    frontrow_ingestion._delete_absent_rows(
        client, _PRODUCTS, _common.context()
    )
    assert client.scripts == []


def test_the_delete_survives_a_driver_returning_no_rows() -> None:
    """The log line must not be what fails a run that deleted nothing."""
    client = _common.client()
    frontrow_ingestion._delete_absent_rows(client, _DSP, _common.context())
    assert client.scripts == ["delete_absent_rows"]


def test_the_uniqueness_check_never_blocks() -> None:
    """A warning which stops a run is worse than no warning."""
    for feed in (_DSP, _MEDIA):
        specs = {
            spec.name: spec
            for spec in frontrow_ingestion.build_ingest_asset(feed).check_specs
        }
        assert specs["source_key_is_unique"].blocking is False


def test_a_duplicate_on_a_non_strict_feed_still_warns() -> None:
    """NA sales duplicates nightly and the reject lets it through.

    That is the one way this check reports a failure.
    """
    counts = _common.counts(20, 19, 0, 20)
    frontrow_ingestion._reject_unloadable_batch(_MEDIA, counts)
    result = frontrow_ingestion._source_key_check(counts)
    assert result.passed is False
    assert result.severity == dagster.AssetCheckSeverity.WARN


# --------------------------------------------------------------------------
# one file version per date
# --------------------------------------------------------------------------


def test_the_batch_is_pruned_to_one_version_before_it_is_counted() -> None:
    """A stranded version reads as a duplicate of every key it shares."""
    client, _ = _common.materialize(
        _DSP,
        copy_into_landing=[("f.parquet", "LOADED", 12, 12)],
        count_landing_keys=[(12, 12, 0, 12)],
        days_since_last_load=[(0,)],
    )
    order = client.scripts
    assert order.index("prune_superseded_landing") < order.index(
        "count_landing_keys"
    )
    assert order.index("prune_superseded_landing") < order.index(
        "merge_into_target"
    )


def test_the_prune_targets_the_landing_table_and_the_file_column() -> None:
    """The target table must never be the one pruned."""
    client = _common.client(prune_superseded_landing=[(4,)])
    frontrow_ingestion._prune_superseded_landing(
        client, _DSP, _common.context()
    )
    stem, mapping = client.calls[0]
    assert stem == "prune_superseded_landing"
    assert mapping["table_name"] == _DSP.landing_table
    assert mapping["scope_expression"] == "source_filename"


def test_a_snapshot_feed_prunes_across_the_whole_table() -> None:
    """A snapshot has no date, so every row belongs to one scope.

    A rejected snapshot would otherwise reject every later one.
    """
    client = _common.client(prune_superseded_landing=[(2,)])
    frontrow_ingestion._prune_superseded_landing(
        client, _PRODUCTS, _common.context()
    )
    stem, mapping = client.calls[0]
    assert stem == "prune_superseded_landing"
    assert mapping["table_name"] == _PRODUCTS.landing_table
    assert mapping["scope_expression"] == "1"


def test_a_rejected_snapshot_recovers_on_the_next_delivery() -> None:
    """The prune must run before the count, or the rejection repeats.

    The gate leaves the bad rows on the table, so only the prune clears them.
    """
    client, _ = _common.materialize(
        _PRODUCTS,
        copy_into_landing=[("full.parquet", "LOADED", 9, 9)],
        count_landing_keys=[(9, 9, 0, 9)],
        snapshot_versions=[(_NEWER_VERSION, _OLDER_VERSION)],
        days_since_last_load=[(0,)],
    )
    order = client.scripts
    assert order.index("prune_superseded_landing") < order.index(
        "count_landing_keys"
    )
    assert "overwrite_target" in order


# --------------------------------------------------------------------------
# rejecting a batch the loaders would apply wrongly
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "feed", [_MEDIA, _SALES, _PRODUCTS, _DSP], ids=lambda f: f.name
)
def test_a_null_key_batch_is_rejected_on_every_feed(
    feed: constants.Feed,
) -> None:
    """A renamed Parquet field resolves to NULL without an error.

    The delete would then remove good rows of that report date.
    """
    with pytest.raises(dagster.Failure, match="NULL key"):
        frontrow_ingestion._reject_unloadable_batch(
            feed, _common.counts(10, 9, 1, 10)
        )


def test_a_duplicate_key_is_rejected_only_on_a_strict_feed() -> None:
    """NA sales duplicates its key nightly; the DSP grain never has."""
    with pytest.raises(dagster.Failure, match="duplicate"):
        frontrow_ingestion._reject_unloadable_batch(
            _DSP, _common.counts(20, 19, 0, 20)
        )
    frontrow_ingestion._reject_unloadable_batch(
        _SALES, _common.counts(20, 19, 0, 20)
    )


def test_a_clean_batch_is_not_rejected() -> None:
    """An empty batch is clean, and must not fail the run."""
    frontrow_ingestion._reject_unloadable_batch(
        _DSP, _common.counts(0, 0, None, 0)
    )
    frontrow_ingestion._reject_unloadable_batch(
        _DSP, _common.counts(12, 12, 0, 12)
    )


def test_a_rejected_batch_is_neither_loaded_nor_cleared() -> None:
    """The rows must stay on the landing table for an operator to read.

    A clear would also let an unchanged retry pass.
    """
    stub = _common.client(
        copy_into_landing=[("f.parquet", "LOADED", 12, 12)],
        count_landing_keys=[(12, 11, 0, 12)],
        days_since_last_load=[(0,)],
    )
    with pytest.raises(dagster.Failure, match="duplicate"):
        _common.run_ingest(_DSP, stub)
    assert "merge_into_target" not in stub.scripts
    assert "delete_absent_rows" not in stub.scripts
    assert "clear_landing" not in stub.scripts


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_every_feed_takes_a_pool_of_its_own(feed: constants.Feed) -> None:
    """A deployment limit of 1 on this pool serializes the feed.

    The landing table is shared state from the COPY to the clear.
    """
    asset = frontrow_ingestion.build_ingest_asset(feed)
    assert asset.op.pool == f"frontrow_{feed.name}"


def test_no_two_feeds_share_a_pool() -> None:
    """A shared pool would serialize feeds that do not touch each other."""
    pools = [
        frontrow_ingestion.build_ingest_asset(feed).op.pool
        for feed in constants.FEEDS
    ]
    assert len(set(pools)) == len(constants.FEEDS)
