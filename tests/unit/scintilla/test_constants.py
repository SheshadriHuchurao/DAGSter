"""Unit tests for sharkninja.scintilla._constants."""

import dataclasses

import pytest

from sharkninja.scintilla import _constants


class TestSharedTable:
    """The table configuration and the names derived from it."""

    def test_derived_names(self) -> None:
        """Asset, Snowflake, stage and S3 names all come from one field."""
        table = _constants.SharedTable("pos_daily", "POS_DAILY")
        assert table.asset_prefix == "scintilla_pos_daily"
        assert table.snowflake_qualified_table == "SCINTILLA.POS_DAILY"
        assert table.stage == "SCINTILLA.POS_DAILY_STAGE"
        assert table.s3_prefix == "scintilla/pos_daily"

    @pytest.mark.parametrize(
        "name", ["pos_daily", "1POS", "POS-DAILY", "POS; DROP", ""]
    )
    def test_unsafe_snowflake_names_are_rejected(self, name: str) -> None:
        """Only plain upper-case identifiers reach SQL and S3 keys."""
        with pytest.raises(ValueError, match="upper case"):
            _constants.SharedTable("pos_daily", name)

    def test_configured_tables_have_unique_destinations(self) -> None:
        """Each shared table loads into its own Snowflake table."""
        names = [t.snowflake_table for t in _constants.SHARED_TABLES]
        assert len(names) == len(set(names))

    def test_configured_tables_and_load_modes(self) -> None:
        """Sales and affinity load incrementally. Runs replace the others."""
        assert {
            (
                t.table,
                t.snowflake_table,
                t.replace_by,
                t.recent_values,
                t.keep_raw,
                t.may_be_empty,
            )
            for t in _constants.SHARED_TABLES
        } == {
            ("omni_item_dim", "OMNI_ITEM_DIM", None, None, True, False),
            ("omni_sales", "OMNI_SALES", "bus_dt", None, True, False),
            ("store_sales", "STORE_SALES", "bus_dt", None, True, False),
            ("upc_attr", "UPC_ATTR", None, None, True, False),
            ("upc_custom_attr", "UPC_CUSTOM_ATTR", None, None, True, True),
            (
                "item_affinity",
                "ITEM_AFFINITY",
                "wm_yr_wk_nbr",
                None,
                True,
                False,
            ),
            ("calendar_dim", "CALENDAR_DIM", None, None, True, False),
            ("upc_sales", "UPC_SALES", "wm_yr_wk_nbr", 8, False, False),
            ("store_dim", "STORE_DIM", None, None, True, False),
            ("dc_dim", "DC_DIM", None, None, True, False),
            ("dc_invt", "DC_INVT", "invt_dt", None, True, False),
            ("store_invt", "STORE_INVT", "bus_dt", None, False, False),
            ("ecom_invt", "ECOM_INVT", "rpt_dt", None, True, False),
            (
                "ecom_instock_pct",
                "ECOM_INSTOCK_PCT",
                "rpt_dt",
                None,
                True,
                False,
            ),
            (
                "fc_ecom_instock_pct",
                "FC_ECOM_INSTOCK_PCT",
                "rpt_dt",
                None,
                True,
                False,
            ),
            (
                "store_fulfillment",
                "STORE_FULFILLMENT",
                "bus_dt",
                None,
                True,
                False,
            ),
            (
                "ecom_returns",
                "ECOM_RETURNS",
                "bus_dt",
                None,
                True,
                False,
            ),
            (
                "ecom_prod_cntnt_score",
                "ECOM_PRODUCT_CONTENT_SCORE",
                None,
                None,
                True,
                False,
            ),
            (
                "store_returns",
                "STORE_RETURNS",
                "rtn_dt",
                None,
                True,
                False,
            ),
            (
                "digital_transactability",
                "DIGITAL_TRANSACTABILITY",
                "rpt_dt",
                None,
                False,
                False,
            ),
            ("dc_alignment", "DC_ALIGNMENT", None, None, True, False),
            ("bkrm_adj", "BKRM_ADJ", "invt_adj_dt", None, True, False),
            ("oos_root_cause", "OOS_ROOT_CAUSE", "bus_dt", None, True, False),
        }

    @pytest.mark.parametrize(
        "kwargs",
        [{"recent_values": 8}, {"replace_by": "wk", "recent_values": 0}],
    )
    def test_recent_values_needs_a_column_and_a_positive_count(
        self, kwargs: dict[str, object]
    ) -> None:
        """A limit only means something for an incremental table."""
        with pytest.raises(ValueError, match="recent_values"):
            _constants.SharedTable("t", "T", **kwargs)  # type: ignore[arg-type]

    @pytest.mark.parametrize("column", ["Bus_Dt", "1day", "bus dt", "x;y", ""])
    def test_unsafe_replace_by_names_are_rejected(self, column: str) -> None:
        """The column name goes into SQL, so only plain names pass."""
        with pytest.raises(ValueError, match="lower case"):
            _constants.SharedTable("t", "T", replace_by=column)


class TestFeeds:
    """The US and CA feeds, and the CA table list."""

    def test_us_names_are_unchanged(self) -> None:
        """US tables keep the names they had before feeds existed."""
        table = _constants.SharedTable("upc_sales", "UPC_SALES")
        assert table.feed == _constants.US_FEED
        assert table.asset_prefix == "scintilla_upc_sales"
        assert table.job_suffix == "upc_sales"
        assert _constants.US_FEED.versions_table == "SCINTILLA.LOADED_VERSIONS"

    def test_ca_names(self) -> None:
        """CA tables land in their own schema, S3 prefix and asset names."""
        table = _constants.SharedTable(
            "upc_sales", "UPC_SALES", feed=_constants.CA_FEED
        )
        assert table.asset_prefix == "scintilla_ca_upc_sales"
        assert table.job_suffix == "ca_upc_sales"
        assert table.snowflake_qualified_table == "SCINTILLA_CA.UPC_SALES"
        assert table.stage == "SCINTILLA_CA.UPC_SALES_STAGE"
        assert table.s3_prefix == "scintilla_ca/upc_sales"
        assert (
            _constants.CA_FEED.versions_table == "SCINTILLA_CA.LOADED_VERSIONS"
        )

    def test_ca_tables_load_like_their_us_tables(self) -> None:
        """Matching Snowflake names and load modes support a union.

        Only the CA-only tables have no US table to match.
        """
        us = {t.table: t for t in _constants.SHARED_TABLES}
        assert len(_constants.CA_SHARED_TABLES) == 18
        ca_only = set()
        for ca in _constants.CA_SHARED_TABLES:
            assert ca.feed == _constants.CA_FEED
            if ca.table not in us:
                ca_only.add(ca.table)
                continue
            assert (
                dataclasses.replace(ca, feed=_constants.US_FEED)
                == us[ca.table]
            )
        assert ca_only == {"import_dc_algn"}
        assert not {
            "ecom_invt",
            "ecom_instock_pct",
            "fc_ecom_instock_pct",
            "digital_transactability",
            "upc_custom_attr",
            "oos_root_cause",
        } & {t.table for t in _constants.CA_SHARED_TABLES}

    def test_mx_names(self) -> None:
        """MX tables land in their own schema, S3 prefix and asset names."""
        table = _constants.SharedTable(
            "upc_sales", "UPC_SALES", feed=_constants.MX_FEED
        )
        assert table.asset_prefix == "scintilla_mx_upc_sales"
        assert table.job_suffix == "mx_upc_sales"
        assert table.snowflake_qualified_table == "SCINTILLA_MX.UPC_SALES"
        assert table.s3_prefix == "scintilla_mx/upc_sales"
        assert (
            _constants.MX_FEED.versions_table == "SCINTILLA_MX.LOADED_VERSIONS"
        )

    def test_mx_tables_load_like_their_us_tables(self) -> None:
        """MX loads the CA set of US tables with the US load settings.

        Only store sales replaces by visit date, because MX has no bus_dt.
        """
        us = {t.table: t for t in _constants.SHARED_TABLES}
        mx = {t.table: t for t in _constants.MX_SHARED_TABLES}
        ca_us_tables = {
            t.table for t in _constants.CA_SHARED_TABLES if t.table in us
        }
        assert set(mx) == ca_us_tables
        assert len(mx) == 17
        for name, table in mx.items():
            assert table.feed == _constants.MX_FEED
            expected = dataclasses.replace(us[name], feed=_constants.MX_FEED)
            if name == "store_sales":
                expected = dataclasses.replace(
                    expected, replace_by="visit_local_dt"
                )
            assert table == expected

    def test_feeds_have_distinct_destinations(self) -> None:
        """No two feeds share a schema, S3 prefix, profile or name prefix."""
        for field in (
            "code",
            "schema_name",
            "s3_prefix",
            "profile_env_var",
            "share_prefix",
            "name_prefix",
        ):
            values = [getattr(feed, field) for feed in _constants.FEEDS]
            assert len(values) == len(set(values)), field

    @pytest.mark.parametrize(
        ("changes", "message"),
        [
            ({"schema_name": "scintilla"}, "upper case"),
            ({"s3_prefix": "Scintilla/x"}, "lower case"),
            ({"name_prefix": "ca"}, "end with an underscore"),
        ],
    )
    def test_unsafe_feed_names_are_rejected(
        self, changes: dict[str, str], message: str
    ) -> None:
        """Feed names go into SQL and S3 keys, so they must be plain."""
        with pytest.raises(ValueError, match=message):
            dataclasses.replace(_constants.CA_FEED, **changes)
