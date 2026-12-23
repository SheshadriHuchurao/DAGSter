"""Tests for the SQL the FrontRow ingestion assets build.

Every statement this module sends to Snowflake is assembled by
``str.format_map`` over a template, so a missing comma or a stray keyword
produces a perfectly valid Python string that only fails as a syntax error at
05:30 in production. These tests render each script for every feed and assert
on the result.
"""

import pytest

from sharkninja.frontrow import _constants as constants
from sharkninja.frontrow.assets import frontrow_ingestion
from tests.unit.frontrow import _common

# It is fine for tests to access protected members.
# pylint: disable=protected-access

_MEDIA = _common.MEDIA
_SALES = _common.SALES
_PRODUCTS = _common.PRODUCTS
_DSP = _common.feed("eu_dsp_asin_perf")


def _ddl(stem: str, feed: constants.Feed, table: str) -> list[str]:
    """The statements one of the two table DDL scripts renders for a feed."""
    return _common.statements(
        _common.render(
            stem,
            {
                "table_name": table,
                "key_column_definitions": (
                    frontrow_ingestion._key_column_definitions(feed)
                ),
            },
        )
    )


def _counting_sql(feed: constants.Feed) -> str:
    """The single statement count_landing_keys renders for a feed."""
    (statement,) = _common.statements(
        _common.render(
            "count_landing_keys",
            {
                "table_name": feed.landing_table,
                "key_column_names": frontrow_ingestion._key_column_names(feed),
                "null_key_predicate": (
                    frontrow_ingestion._null_key_predicate(feed)
                ),
                "run_id": "run-abc",
            },
        )
    )
    return statement


def _merge_sql(feed: constants.Feed) -> str:
    """The single statement merge_into_target renders for a feed."""
    (statement,) = _common.statements(
        _common.render(
            "merge_into_target",
            {
                "table_name": feed.name,
                "landing_table_name": feed.landing_table,
                "key_column_names": frontrow_ingestion._key_column_names(feed),
                "source_key_column_names": (
                    frontrow_ingestion._source_key_column_names(feed)
                ),
                "join_condition": frontrow_ingestion._join_condition(feed),
                "order_by": frontrow_ingestion._order_by(feed),
            },
        )
    )
    return statement


def _prune_sql(feed: constants.Feed) -> str:
    """The single statement prune_superseded_landing renders for a feed."""
    (statement,) = _common.statements(
        _common.render(
            "prune_superseded_landing",
            dict(
                zip(
                    ("scope_expression", "scope_reference"),
                    frontrow_ingestion._prune_scope(feed),
                ),
                table_name=feed.landing_table,
            ),
        )
    )
    return statement


def _delete_absent_sql(feed: constants.Feed) -> str:
    """The single statement delete_absent_rows renders for a feed."""
    (statement,) = _common.statements(
        _common.render(
            "delete_absent_rows",
            {
                "table_name": feed.name,
                "landing_table_name": feed.landing_table,
                "date_column_name": constants.REPORT_DATE.name,
                "join_condition": frontrow_ingestion._join_condition(feed),
                "null_key_predicate": (
                    frontrow_ingestion._null_key_predicate(feed)
                ),
            },
        )
    )
    return statement


def _clear_sql(feed: constants.Feed) -> str:
    """The single statement clear_landing renders for a feed."""
    (statement,) = _common.statements(
        _common.render(
            "clear_landing",
            {
                "table_name": feed.landing_table,
                "run_id": "run-abc",
                "retention_days": "7",
            },
        )
    )
    return statement


def _overwrite_sql(feed: constants.Feed) -> str:
    """The single statement overwrite_target renders for a feed."""
    (statement,) = _common.statements(
        _common.render(
            "overwrite_target",
            {
                "table_name": feed.name,
                "landing_table_name": feed.landing_table,
                "key_column_names": frontrow_ingestion._key_column_names(feed),
                "order_by": frontrow_ingestion._order_by(feed),
                "run_id": "run-abc",
            },
        )
    )
    return statement


_SNAPSHOT_FEEDS = [f for f in constants.FEEDS if f.snapshot]
_DATED_FEEDS = [f for f in constants.FEEDS if not f.snapshot]


# --------------------------------------------------------------------------
# feed declarations
# --------------------------------------------------------------------------


def test_each_dataset_is_declared_once_and_bound_to_both_zones() -> None:
    """A pair may differ by zone and by nothing else.

    The feeds are generated rather than written out, so the EU and NA halves
    of a pair cannot drift apart in key, tiebreak or load mode.
    """
    for suffix in (
        "media",
        "sales",
        "currency_rates",
        "dsp_asin_perf",
        "asin_sku",
    ):
        eu = _common.feed(f"eu_{suffix}")
        na = _common.feed(f"na_{suffix}")
        assert eu.key == na.key
        assert eu.tiebreak == na.tiebreak
        assert eu.snapshot == na.snapshot
        assert eu.description == na.description
        assert eu.prefix != na.prefix


def test_the_products_directory_is_not_named_after_its_table() -> None:
    """The vendor's folder is ``products``; the table is ``asin_sku``."""
    assert _PRODUCTS.prefix.endswith("/products")
    assert _PRODUCTS.name.endswith("asin_sku")


def test_only_the_products_feeds_load_as_snapshots() -> None:
    """A dated feed's landing table holds one report date, not the world."""
    snapshots = {f.name for f in constants.FEEDS if f.snapshot}
    assert snapshots == {"eu_asin_sku", "na_asin_sku"}


def test_dsp_asin_perf_keys_on_the_whole_line_item_grain() -> None:
    """The coarse grain is not unique.

    The field names are literal here. Read from the constants, both sides of
    the test would move together.
    """
    assert [column.name for column in _DSP.key] == [
        "report_date",
        "order_id",
        "line_item_id",
        "asin",
        "conversion_type",
    ]
    assert frontrow_ingestion._key_column_sources(_DSP).split(
        ",\n        "
    ) == [
        "$1:DataDate::date",
        "$1:orderId::number",
        "$1:lineItemId::number",
        "$1:asin::varchar",
        "$1:conversionType::varchar",
    ]


def test_the_dsp_identifiers_stay_exact() -> None:
    """orderId and lineItemId are 18-digit opaque ids, not measures.

    A float type would round them together and merge unrelated line items.
    """
    for column in (constants.ORDER_ID, constants.LINE_ITEM_ID):
        assert column.sql_type == "NUMBER"
        assert column.source.endswith("::number")


def test_the_dsp_directory_keeps_the_vendor_spelling() -> None:
    """The vendor folder uses hyphens. The table name uses underscores.

    A stage over the wrong spelling finds no file and fails at run time.
    """
    for zone in ("shark_ninja", "shark_ninja_na"):
        feed = _common.feed(
            f"{'eu' if zone == 'shark_ninja' else 'na'}_dsp_asin_perf"
        )
        assert feed.prefix == (
            f"frontrow-prod/{zone}/daily-media-and-sales/dsp-asin-perf"
        )
        assert feed.name.endswith("dsp_asin_perf")


def test_only_the_dsp_feeds_fail_on_a_duplicate_key() -> None:
    """The DSP grain has no duplicate. NA sales has 450 every night.

    A block on the sales feeds would fail the job every night.
    """
    strict = {f.name for f in constants.FEEDS if f.strict_key}
    assert strict == {"eu_dsp_asin_perf", "na_dsp_asin_perf"}


def test_the_copy_history_lookback_stays_inside_its_retention() -> None:
    """copy_history keeps 14 days, and a request for the boundary fails.

    is_fresh blocks on all ten assets, so a failure stops the job.
    """
    assert constants.COPY_HISTORY_LOOKBACK_DAYS < 14
    assert constants.COPY_HISTORY_LOOKBACK_DAYS > constants.MAX_DAYS_STALE


# --------------------------------------------------------------------------
# fragment builders
# --------------------------------------------------------------------------


def test_key_column_definitions_pairs_every_name_with_a_type() -> None:
    """Each key column renders as a name/type pair for the DDL."""
    assert frontrow_ingestion._key_column_definitions(_MEDIA) == (
        "report_date DATE,\n"
        "    asin_marketplace VARCHAR,\n"
        "    campaign_type VARCHAR"
    )


def test_key_column_names_are_comma_separated() -> None:
    """Key names render as a column list usable in SELECT and PARTITION BY."""
    assert (
        frontrow_ingestion._key_column_names(_MEDIA)
        == "report_date, asin_marketplace, campaign_type"
    )
    assert (
        frontrow_ingestion._key_column_names(_PRODUCTS) == "asin_marketplace"
    )


def test_key_column_sources_quote_the_spaced_parquet_field() -> None:
    """``Campaign Type`` contains a space and must stay double-quoted."""
    sources = frontrow_ingestion._key_column_sources(_MEDIA)
    assert '$1:"Campaign Type"::varchar' in sources
    assert sources.count("$1:") == len(_MEDIA.key)


def test_join_condition_is_null_safe() -> None:
    """Plain ``=`` would re-insert NULL-keyed rows on every reload."""
    condition = frontrow_ingestion._join_condition(_PRODUCTS)
    assert condition == (
        "equal_null(tgt.asin_marketplace, src.asin_marketplace)"
    )
    assert " = " not in frontrow_ingestion._join_condition(_MEDIA)


def test_null_key_predicate_covers_every_key_column() -> None:
    """The NULL-key count must consider every column in the key."""
    assert frontrow_ingestion._null_key_predicate(_MEDIA) == (
        "report_date IS NULL OR asin_marketplace IS NULL "
        "OR campaign_type IS NULL"
    )


def test_order_by_always_ends_in_a_total_tiebreak() -> None:
    """Without hash(raw_data) the media survivor would vary between runs."""
    for feed in constants.FEEDS:
        order_by = frontrow_ingestion._order_by(feed)
        assert order_by.startswith("_source_modified_at DESC")
        assert order_by.endswith("hash(raw_data)")


def test_sales_order_by_prefers_the_more_populated_row() -> None:
    """All eight metrics count, not one column standing in for the rest.

    The Parquet field names are asserted literally rather than against the
    constant they come from: a typo there would move both sides of the
    comparison and the test would still pass.
    """
    order_by = frontrow_ingestion._order_by(_SALES)
    for field in (
        "customerReturns_manu",
        "shippedUnits_manu",
        "orderedUnits",
        "orderedRevenue_amount",
        "orderedRevenue_EUR",
        "shippedCogs_manu_EUR",
        "shippedRevenue_manu_EUR",
        "glanceViews",
    ):
        assert f"iff(raw_data:{field} is null, 0, 1)" in order_by
    assert order_by.count("iff(raw_data:") == 8
    assert "desc, hash(raw_data)" in order_by


def test_media_has_no_invented_business_tiebreak() -> None:
    """Nothing tells us which conflicting media variant is authoritative."""
    assert _MEDIA.tiebreak == ""


def test_order_by_puts_a_tiebreak_between_recency_and_the_hash() -> None:
    """A tiebreak has to outrank the hash to decide anything.

    ``hash(raw_data)`` is arbitrary -- it only stops the ordering tying -- so
    a tiebreak placed after it would never be reached.
    """
    assert frontrow_ingestion._order_by(_SALES) == (
        f"_source_modified_at DESC, {_SALES.tiebreak}, hash(raw_data)"
    )


def test_order_by_omits_the_term_for_a_feed_with_no_tiebreak() -> None:
    """An empty tiebreak must not render as a stray ORDER BY term."""
    assert frontrow_ingestion._order_by(_MEDIA) == (
        "_source_modified_at DESC, hash(raw_data)"
    )


# --------------------------------------------------------------------------
# table DDL
# --------------------------------------------------------------------------


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_create_table_renders_one_statement_per_feed(
    feed: constants.Feed,
) -> None:
    """The target DDL carries the key columns and no run marker."""
    create = _ddl("create_table", feed, feed.name)[0]
    assert create.startswith(f"CREATE TABLE IF NOT EXISTS {feed.name} (")
    for column in feed.key:
        assert f"{column.name} {column.sql_type}" in create
    assert "raw_data VARIANT" in create
    # AGENTS.md: every table's tracking column is _loaded_at TIMESTAMP_TZ.
    assert "_loaded_at TIMESTAMP_TZ NOT NULL" in create
    assert "_source_modified_at TIMESTAMP_NTZ NOT NULL" in create
    assert "_run_id" not in create
    # The raw store keeps Fail-safe; only the landing scratch is transient.
    assert "TRANSIENT" not in create.upper()


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_landing_table_carries_the_run_id(feed: constants.Feed) -> None:
    """A run must be able to clear its own rows and nobody else's."""
    create = _ddl("create_landing_table", feed, feed.landing_table)[0]
    assert create.startswith("CREATE TRANSIENT TABLE IF NOT EXISTS")
    assert "_run_id VARCHAR NOT NULL" in create
    assert "_loaded_at TIMESTAMP_TZ NOT NULL" in create
    assert "_source_modified_at TIMESTAMP_NTZ NOT NULL" in create


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_landing_table_is_transient_and_never_replaced(
    feed: constants.Feed,
) -> None:
    """Scratch space between runs, so Fail-safe on it is pure waste."""
    sql = _common.render(
        "create_landing_table",
        {
            "table_name": feed.landing_table,
            "key_column_definitions": (
                frontrow_ingestion._key_column_definitions(feed)
            ),
        },
    )
    assert _common.statements(sql)[0].startswith(
        f"CREATE TRANSIENT TABLE IF NOT EXISTS {feed.landing_table} ("
    )
    # CREATE OR REPLACE would discard the COPY load metadata.
    assert "OR REPLACE" not in sql.upper()


@pytest.mark.parametrize(
    "stem", ["create_table", "create_landing_table"], ids=lambda s: s
)
@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_table_ddl_is_a_single_create_with_no_reconciliation(
    feed: constants.Feed, stem: str
) -> None:
    """Every FrontRow table is created by this DDL and never migrated by it.

    None of these table names existed before the rebuild, so there is no
    earlier revision's shape to converge on and no ALTER to carry. A key
    column added later reaches a table which already exists only by dropping
    it, which is the operator's call rather than something this DDL should
    attempt silently.
    """
    table = feed.name if stem == "create_table" else feed.landing_table
    (create,) = _ddl(stem, feed, table)
    assert create.startswith("CREATE")
    assert "ALTER TABLE" not in create


def test_create_file_format_renders() -> None:
    """The shared parquet file format renders as a single statement."""
    (statement,) = _common.statements(
        _common.render(
            "create_file_format",
            {"file_format_name": constants.FILE_FORMAT_NAME},
        )
    )
    assert statement == (
        f"CREATE FILE FORMAT IF NOT EXISTS {constants.FILE_FORMAT_NAME}\n"
        "TYPE = PARQUET"
    )


# --------------------------------------------------------------------------
# load and audit statements
# --------------------------------------------------------------------------


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_copy_into_landing_matches_columns_to_values(
    feed: constants.Feed,
) -> None:
    """The COPY's column list and its SELECT must line up."""
    (statement,) = _common.statements(
        _common.render(
            "copy_into_landing",
            {
                "table_name": feed.landing_table,
                "stage_name": feed.stage,
                "file_format_name": constants.FILE_FORMAT_NAME,
                "key_column_names": frontrow_ingestion._key_column_names(feed),
                "key_column_sources": (
                    frontrow_ingestion._key_column_sources(feed)
                ),
                "run_id": "run-abc",
            },
        )
    )
    target_columns = statement.split("(", 1)[1].split(")", 1)[0]
    selected = statement.split("SELECT", 1)[1].split("FROM @", 1)[0]
    assert len(target_columns.split(",")) == len(selected.split(","))
    assert f"FROM @{feed.stage}" in statement
    assert "metadata$file_last_modified" in statement
    assert "'run-abc'" in statement
    # No FORCE: the per-table load metadata is what makes this incremental.
    assert "FORCE" not in statement.upper()
    # Both timestamps come from the COPY, not a column DEFAULT:
    # _source_modified_at is only available as file metadata, and a missing
    # _loaded_at would silently disable the age prune.
    assert "current_timestamp() AS loaded_at" in statement
    assert "_source_modified_at" in statement


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_merge_renders_a_balanced_upsert(feed: constants.Feed) -> None:
    """The MERGE dedupes its source and inserts matching arity."""
    statement = _merge_sql(feed)
    assert statement.startswith(f"MERGE INTO {feed.name} AS tgt")
    assert f"FROM {feed.landing_table}" in statement
    # The QUALIFY is what stops MERGE raising on the media feed's duplicates.
    assert "QUALIFY row_number() OVER (" in statement
    assert f"PARTITION BY {frontrow_ingestion._key_column_names(feed)}" in (
        statement
    )
    assert "equal_null(" in statement
    insert_columns = statement.split("INSERT (", 1)[1].split(")", 1)[0]
    values = statement.rsplit("VALUES (", 1)[1].rsplit(")", 1)[0]
    assert len(insert_columns.split(",")) == len(values.split(","))
    for column in feed.key:
        assert f"src.{column.name}" in values


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_merge_consumes_the_whole_landing_table(feed: constants.Feed) -> None:
    """A batch stranded by a dead run has to be picked up by the next one.

    The MERGE can absorb it where the overwrite cannot: it upserts rather than
    replacing, and its WHEN MATCHED guard stops a superseded file pushing old
    values back over a newer restatement.

    The guard needs no NULL arm. create_table.sql declares
    _source_modified_at NOT NULL and never migrates a table, so a target row
    holding NULL there cannot exist.
    """
    statement = _merge_sql(feed)
    assert "_run_id" not in statement
    assert (
        "WHEN MATCHED AND src._source_modified_at > tgt._source_modified_at"
        in statement
    )
    assert "IS NULL" not in statement


@pytest.mark.parametrize("feed", _SNAPSHOT_FEEDS, ids=lambda f: f.name)
def test_overwrite_replaces_the_target_in_one_statement(
    feed: constants.Feed,
) -> None:
    """DELETE then INSERT would leave the target empty if the run died."""
    statement = _overwrite_sql(feed)
    assert statement.startswith(f"INSERT OVERWRITE INTO {feed.name} (")
    assert f"FROM {feed.landing_table}" in statement
    assert "DELETE" not in statement.upper()
    # Same dedupe as the MERGE, so a duplicated key inside a snapshot
    # resolves the same way either loader sees it.
    assert "QUALIFY row_number() OVER (" in statement
    insert_columns = statement.split("(", 1)[1].split(")", 1)[0]
    selected = statement.split("SELECT\n", 1)[1].split("FROM ", 1)[0]
    assert len(insert_columns.split(",")) == len(selected.split(","))


@pytest.mark.parametrize("feed", _SNAPSHOT_FEEDS, ids=lambda f: f.name)
def test_overwrite_sources_only_this_runs_snapshot(
    feed: constants.Feed,
) -> None:
    """Sourcing the whole landing table would mix snapshot versions.

    The overwrite takes the newest _source_modified_at rather than this run's
    rows. Scoping to the run instead would strand a batch left by a run which
    died after its COPY, since COPY never offers those files again; scoping to
    nothing would let two versions land in one target.
    """
    statement = _overwrite_sql(feed)
    assert "WITH newest AS (" in statement
    assert "max(_source_modified_at) AS version" in statement
    assert "WHERE _source_modified_at = (SELECT newest.version" in statement
    assert "_run_id" not in statement
    assert statement.index("WHERE _source_modified_at") < statement.index(
        "QUALIFY"
    )


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_clear_landing_is_scoped_to_this_run(feed: constants.Feed) -> None:
    """A run clears its own rows so overlapping runs cannot lose data."""
    statement = _clear_sql(feed)
    assert statement.startswith(f"DELETE FROM {feed.landing_table}")
    assert "_run_id = 'run-abc'" in statement
    assert "dateadd('day', -7, current_timestamp())" in statement
    # sysdate() is TIMESTAMP_NTZ; _loaded_at is TIMESTAMP_TZ, so the
    # comparison has to be against a value of the same variant.
    assert "sysdate()" not in statement
    # TRUNCATE would discard the COPY load metadata and re-ingest everything.
    assert "TRUNCATE" not in statement.upper()


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_clear_landing_prunes_on_the_load_time_not_the_file_time(
    feed: constants.Feed,
) -> None:
    """A file copied seconds ago can carry a year-old _source_modified_at.

    Pruning on that would put a freshly landed and not yet loaded batch inside
    the retention window.
    """
    statement = _clear_sql(feed)
    assert "_loaded_at <" in statement
    assert "_source_modified_at" not in statement


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_key_count_targets_the_landing_table(feed: constants.Feed) -> None:
    """Counting the merged target could never fail -- it is deduped by then."""
    statement = _counting_sql(feed)
    assert f"FROM {feed.landing_table}" in statement
    assert f"FROM {feed.name}\n" not in statement
    # GROUP BY, not count(DISTINCT ...): the latter skips NULL-bearing rows
    # while the loaders' PARTITION BY groups them, hiding a duplicate.
    assert (
        f"GROUP BY {frontrow_ingestion._key_column_names(feed)}" in statement
    )
    assert "count(DISTINCT" not in statement
    assert "count_if(" in statement


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_key_count_reads_the_landing_table_once(feed: constants.Feed) -> None:
    """Four numbers, one pass.

    The distinct count used to come from a second SELECT DISTINCT over the
    same table -- a full extra scan, 2.5M rows for eu_media, every run.
    """
    statement = _counting_sql(feed)
    assert statement.count(f"FROM {feed.landing_table}") == 1
    assert "SELECT DISTINCT" not in statement


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_key_count_coalesces_every_aggregate(feed: constants.Feed) -> None:
    """Nothing new in the bucket means no rows to aggregate at all.

    ``sum()`` over an empty grouping is NULL, and NULL compares equal to
    nothing -- including 0 -- so an uncoalesced count would fail the
    uniqueness check on every feed on every quiet day.
    """
    assert _counting_sql(feed).count("coalesce(sum(") == 3


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_key_count_reports_this_runs_rows_separately(
    feed: constants.Feed,
) -> None:
    """The uniqueness counts audit everything; the snapshot guard needs ours.

    The MERGE consumes every landing row, so a scoped total would let a
    stranded batch reach the target unaudited -- but the overwrite must know
    what this run landed, or a stranded batch alone would rebuild the target
    from an older snapshot.
    """
    statement = _counting_sql(feed)
    assert statement.startswith("WITH per_key AS (")
    assert "count_if(_run_id = 'run-abc') AS run_rows_in_key" in statement
    # _landing_key_counts unpacks the row positionally, so the order of the
    # outer SELECT is the contract.
    outer = statement[statement.rindex("SELECT") :]
    assert [
        alias
        for alias in (
            "AS total_rows",
            "AS distinct_keys",
            "AS null_key_rows",
            "AS run_rows",
        )
        if alias in outer
    ] == [
        "AS total_rows",
        "AS distinct_keys",
        "AS null_key_rows",
        "AS run_rows",
    ]
    assert outer.index("AS total_rows") < outer.index("AS run_rows")


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_freshness_measures_ingestion_not_report_date(
    feed: constants.Feed,
) -> None:
    """Freshness reads the COPY history, not rows in the target.

    An empty file, or a retry which copies nothing because the first attempt
    already marked those files loaded, both leave the target unchanged. The
    COPY event is recorded either way.
    """
    (statement,) = _common.statements(
        _common.render(
            "days_since_last_load",
            {
                "landing_table_name": feed.landing_table,
                "lookback_days": str(constants.COPY_HISTORY_LOOKBACK_DAYS),
            },
        )
    )
    assert "copy_history" in statement
    assert f"'{feed.landing_table}'" in statement
    assert "report_date" not in statement
    assert "max(_loaded_at)" not in statement


# --------------------------------------------------------------------------
# the delete arm
# --------------------------------------------------------------------------


@pytest.mark.parametrize("feed", _DATED_FEEDS, ids=lambda f: f.name)
def test_delete_is_scoped_to_the_dates_the_batch_carries(
    feed: constants.Feed,
) -> None:
    """A delete without the date test would empty every other date."""
    statement = _delete_absent_sql(feed)
    assert statement.startswith(f"DELETE FROM {feed.name} AS tgt")
    assert (
        f"tgt.{constants.REPORT_DATE.name} = reloaded.reloaded_date"
        in statement
    )
    assert "NOT EXISTS" in statement


@pytest.mark.parametrize("feed", _DATED_FEEDS, ids=lambda f: f.name)
def test_delete_cannot_reach_a_row_the_batch_just_delivered(
    feed: constants.Feed,
) -> None:
    """The version test makes the delete safe to run again.

    A row this batch delivered holds the version of the batch.
    """
    assert "tgt._source_modified_at < reloaded.version" in _delete_absent_sql(
        feed
    )


@pytest.mark.parametrize("feed", _DATED_FEEDS, ids=lambda f: f.name)
def test_delete_matches_rows_the_same_way_the_merge_does(
    feed: constants.Feed,
) -> None:
    """A delete joining on anything but the merge key would drop live rows."""
    condition = frontrow_ingestion._join_condition(feed)
    assert condition in _delete_absent_sql(feed)
    assert condition in _merge_sql(feed)


@pytest.mark.parametrize("feed", _DATED_FEEDS, ids=lambda f: f.name)
def test_delete_filters_the_target_before_the_anti_join(
    feed: constants.Feed,
) -> None:
    """Statement order is the whole cost of this script.

    The guards cut it from 134.0s to 1.7s. See frontrow.md.
    """
    statement = _delete_absent_sql(feed)
    assert "GROUP BY 1" in statement
    assert statement.index("reloaded.version") < statement.index("NOT EXISTS")


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_copy_considers_parquet_files_only(feed: constants.Feed) -> None:
    """A 0-byte folder placeholder sits in the NA dsp-asin-perf prefix.

    Snowflake skips it today. The pattern makes that a rule of the loader.
    """
    (statement,) = _common.statements(
        _common.render(
            "copy_into_landing",
            {
                "table_name": feed.landing_table,
                "stage_name": feed.stage,
                "file_format_name": constants.FILE_FORMAT_NAME,
                "key_column_names": frontrow_ingestion._key_column_names(feed),
                "key_column_sources": (
                    frontrow_ingestion._key_column_sources(feed)
                ),
                "run_id": "run-abc",
            },
        )
    )
    assert "PATTERN = '.*[.]parquet'" in statement
    assert "FORCE" not in statement


# --------------------------------------------------------------------------
# one file version per date
# --------------------------------------------------------------------------


@pytest.mark.parametrize("feed", constants.FEEDS, ids=lambda f: f.name)
def test_the_prune_keeps_the_newest_version_of_each_scope(
    feed: constants.Feed,
) -> None:
    """It must delete from the landing table, and only older rows."""
    statement = _prune_sql(feed)
    assert statement.startswith(f"DELETE FROM {feed.landing_table}")
    assert "superseded._source_modified_at < newest.version" in statement
    assert "GROUP BY 1" in statement


@pytest.mark.parametrize("feed", _DATED_FEEDS, ids=lambda f: f.name)
def test_a_dated_feed_prunes_within_one_source_file(
    feed: constants.Feed,
) -> None:
    """Without a scope it would keep one version for the whole table."""
    column = "source_filename"
    assert frontrow_ingestion._prune_scope(feed) == (
        column,
        f"superseded.{column}",
    )
    assert f"superseded.{column} = newest.scope" in _prune_sql(feed)


@pytest.mark.parametrize("feed", _SNAPSHOT_FEEDS, ids=lambda f: f.name)
def test_a_snapshot_feed_prunes_across_the_whole_table(
    feed: constants.Feed,
) -> None:
    """A new snapshot must supersede every row of an older one.

    Without this a rejected snapshot stays and rejects every later one.
    """
    assert frontrow_ingestion._prune_scope(feed) == ("1", "1")
    assert "1 = newest.scope" in _prune_sql(feed)


@pytest.mark.parametrize("feed", _DATED_FEEDS, ids=lambda f: f.name)
def test_a_dated_feed_never_prunes_on_the_report_date(
    feed: constants.Feed,
) -> None:
    """A NULL date must reach the gate, so the prune cannot discard it."""
    statement = " ".join(_prune_sql(feed).split())
    assert constants.REPORT_DATE.name not in statement
    assert "whole_table" not in statement


@pytest.mark.parametrize("feed", _DATED_FEEDS, ids=lambda f: f.name)
def test_delete_skips_a_date_whose_batch_holds_a_null_key(
    feed: constants.Feed,
) -> None:
    """A NULL-key batch matches no target key, so it deletes nothing.

    An overlapping run can replace the batch after the check.
    """
    predicate = frontrow_ingestion._null_key_predicate(feed)
    assert f"HAVING count_if({predicate}) = 0" in _delete_absent_sql(feed)
