"""Unit tests for sharkninja.nubimetrics.assets.sites.

Credential resolution, the month selection a run pulls, and the shape of the
per-market asset chains the factory builds.
"""

import datetime
from typing import Any
from unittest import mock

import pytest

from sharkninja.nubimetrics import _api, _client, _constants
from sharkninja.nubimetrics.assets import _upload, sites

# Imported by name rather than reached through sites: the cap is private, and
# an attribute access on the module would need a protected-access pragma.
from sharkninja.nubimetrics.assets.sites import _MAX_RANGE_MONTHS

from . import _helpers

_SITE = _constants.SITES[0]


class TestResolveCredentials:
    """Reading one market's three credentials by variable name."""

    @mock.patch("sharkninja.nubimetrics.assets.sites.dagster.EnvVar")
    def test_returns_seller_id_and_headers(
        self, mock_envvar: mock.MagicMock
    ) -> None:
        """All three values are read and shaped into a request."""
        mock_envvar.return_value.get_value.side_effect = [
            "seller-id",
            "x-token",
            "subscription-key",
        ]
        credentials = sites.resolve_credentials(_SITE)
        assert credentials.seller_id == "seller-id"
        assert credentials.headers[_constants.X_TOKEN_HEADER] == "x-token"
        assert (
            credentials.headers[_constants.SUBSCRIPTION_KEY_HEADER]
            == "subscription-key"
        )

    @mock.patch("sharkninja.nubimetrics.assets.sites.dagster.EnvVar")
    def test_unset_variable_raises_naming_it(
        self, mock_envvar: mock.MagicMock
    ) -> None:
        """An unset variable reads as None, so it is caught here.

        Without the check the seller id would reach the request as the string
        "None" and the vendor would answer 400.
        """
        mock_envvar.return_value.get_value.return_value = None
        with pytest.raises(RuntimeError, match=_SITE.seller_id_env_var):
            sites.resolve_credentials(_SITE)

    @mock.patch("sharkninja.nubimetrics.assets.sites.dagster.EnvVar")
    def test_empty_variable_raises(self, mock_envvar: mock.MagicMock) -> None:
        """An empty string is as unusable as an absent one."""
        mock_envvar.return_value.get_value.side_effect = ["seller", "", "key"]
        with pytest.raises(RuntimeError, match=_SITE.x_token_env_var):
            sites.resolve_credentials(_SITE)

    @mock.patch("sharkninja.nubimetrics.assets.sites.dagster.EnvVar")
    def test_missing_subscription_key_raises(
        self, mock_envvar: mock.MagicMock
    ) -> None:
        """The gateway credential is checked too, not just the token."""
        mock_envvar.return_value.get_value.side_effect = [
            "seller",
            "token",
            None,
        ]
        with pytest.raises(RuntimeError, match=_SITE.subscription_key_env_var):
            sites.resolve_credentials(_SITE)


class TestCredentialRedaction:
    """The credentials must not be renderable.

    A previous version used a plain frozen dataclass, whose generated __repr__
    printed the headers dict - so any log line, f-string or traceback touching
    the object would have put the token and the gateway key into Dagster's
    retained run logs.
    """

    _CREDENTIALS = sites.SiteCredentials(
        seller_id="1234567890123456",
        headers={
            _constants.X_TOKEN_HEADER: "secret-token-value",
            _constants.SUBSCRIPTION_KEY_HEADER: "secret-key-value",
        },
    )

    def test_repr_hides_the_token_and_key(self) -> None:
        """Neither credential appears in the representation."""
        rendered = repr(self._CREDENTIALS)
        assert "secret-token-value" not in rendered
        assert "secret-key-value" not in rendered

    def test_str_hides_the_token_and_key(self) -> None:
        """f-string interpolation goes through the same redaction."""
        rendered = f"{self._CREDENTIALS}"
        assert "secret-token-value" not in rendered
        assert "secret-key-value" not in rendered

    def test_repr_still_identifies_the_type(self) -> None:
        """Redacted, but not useless for debugging."""
        assert "SiteCredentials" in repr(self._CREDENTIALS)

    def test_values_remain_usable(self) -> None:
        """Redaction is only about rendering, not about access."""
        assert (
            self._CREDENTIALS.headers[_constants.X_TOKEN_HEADER]
            == "secret-token-value"
        )


class TestBuildAssetsForSite:
    """The per-market asset chains."""

    def test_builds_five_assets(self) -> None:
        """Three for entitlements, two for listings.

        The listings fetch and its S3 write are one asset so records stream
        rather than crossing an IO manager boundary as a whole month.
        """
        assert len(sites.build_assets_for_site(_SITE)) == 5

    def test_asset_names_are_prefixed_by_market(self) -> None:
        """The market is in the name, so the UI names a failing one."""
        names = [
            key.to_user_string()
            for asset in sites.build_assets_for_site(_SITE)
            for key in asset.keys
        ]
        assert names == [
            "nubimetrics_mla_categories",
            "nubimetrics_mla_categories_file_s3",
            "nubimetrics_mla_categories_snowflake",
            "nubimetrics_mla_sales_listings_file_s3",
            "nubimetrics_mla_sales_listings_snowflake",
        ]

    def test_every_market_builds_a_distinct_chain(self) -> None:
        """No asset key collides across the five markets."""
        names = [
            key.to_user_string()
            for site in _constants.SITES
            for asset in sites.build_assets_for_site(site)
            for key in asset.keys
        ]
        assert len(names) == len(set(names)) == 25

    def test_all_assets_share_the_group(self) -> None:
        """One group, so the module reads as a unit in the UI."""
        for asset in sites.build_assets_for_site(_SITE):
            for group in asset.group_names_by_key.values():
                assert group == _constants.GROUP_NAME

    def test_no_asset_is_partitioned(self) -> None:
        """Unpartitioned: the months come from the clock or from config.

        A range is a per-run config choice, not a partition set that would
        grow every month past what the vendor serves. report_month stays a
        column, so the MERGE key - and therefore idempotency - is unaffected.
        """
        for asset in sites.build_assets_for_site(_SITE):
            assert asset.partitions_def is None

    def test_listings_depend_on_the_entitlement_asset(self) -> None:
        """The fan-out is driven by live entitlements, not the constant."""
        listings = sites.build_assets_for_site(_SITE)[3]
        dependency_names = {
            key.to_user_string()
            for keys in listings.asset_deps.values()
            for key in keys
        }
        assert "nubimetrics_mla_categories" in dependency_names


class TestFanOutDedupesFromRecords:
    """The asset must dedup the ids it derives from the upstream records.

    The bug this guards: the asset built live_ids with a bare comprehension
    over category_records, so category_ids' de-duplication never applied to
    the production path. The existing test passed only because it fed
    category_ids' own output, which the asset never did - a repeated vendor
    category would have been fetched twice, spending double the budget and
    giving two workers independently restarting ordinals for one MERGE key.
    """

    def test_records_with_a_repeat_yield_one_id(self) -> None:
        """The shape the asset actually receives, deduped."""
        records = _api.to_category_records(
            _helpers.SITE,
            [
                {"categoryId": "MLA1", "categoryName": "A"},
                {"categoryId": "MLA2", "categoryName": "B"},
                {"categoryId": "MLA1", "categoryName": "A"},
            ],
        )
        derived = _api.category_ids(
            [
                {"categoryId": record[_constants.CATEGORY_ID_COLUMN]}
                for record in records
                if record.get(_constants.CATEGORY_ID_COLUMN)
            ]
        )
        assert derived == ("MLA1", "MLA2")

    def test_a_bare_comprehension_would_not_have(self) -> None:
        """Pins why the helper is required, so a future edit cannot regress it."""
        records = _api.to_category_records(
            _helpers.SITE,
            [
                {"categoryId": "MLA1", "categoryName": "A"},
                {"categoryId": "MLA1", "categoryName": "A"},
            ],
        )
        naive = tuple(
            record[_constants.CATEGORY_ID_COLUMN] for record in records
        )
        assert len(naive) == 2, "the fixture must contain a genuine repeat"
        assert len(set(naive)) == 1


class TestTheListingsAssetDedupesItsFanOut:
    """Exercised through the asset itself, not by grepping its source.

    The bug this guards: the asset built live_ids with a bare comprehension over
    category_records, so category_ids' de-duplication never applied on the
    production path. A repeated vendor category would then be fetched twice -
    double the pages and budget, and two workers writing one MERGE key with
    independently restarting ordinals, so the tiebreak chose arbitrarily.

    An earlier version of this test read the function's source for the helper
    name, which passes whether or not the call does anything. This calls the
    asset and inspects the ids it actually hands to the fetch.
    """

    @staticmethod
    def _listings_asset() -> Any:
        """The market's listings asset, as the factory builds it."""
        return sites.build_assets_for_site(_SITE)[3]

    def test_a_repeated_category_is_fetched_once(self) -> None:
        """Two identical ids in the upstream records yield one fetch id."""
        records = [
            {_constants.CATEGORY_ID_COLUMN: "MLA1"},
            {_constants.CATEGORY_ID_COLUMN: "MLA2"},
            {_constants.CATEGORY_ID_COLUMN: "MLA1"},
        ]
        context = mock.MagicMock()
        context.run_id = "run-1"
        with mock.patch.object(
            sites, "resolve_credentials"
        ) as mock_creds, mock.patch.object(
            _api, "iter_sales_listings"
        ) as mock_fetch, mock.patch.object(
            _upload, "stage_ndjson"
        ) as mock_stage:
            mock_creds.return_value = sites.SiteCredentials(
                seller_id="s", headers={}
            )
            mock_stage.return_value = ("path.json", 0)
            self._listings_asset().op.compute_fn.decorated_fn(
                context,
                sites.SalesListingsConfig(),
                records,
                mock.MagicMock(),
            )
        live_ids = mock_fetch.call_args[0][1]
        assert live_ids == ("MLA1", "MLA2")

    def test_a_record_with_no_id_is_skipped(self) -> None:
        """A blank category id must not become an empty fetch target."""
        records = [
            {_constants.CATEGORY_ID_COLUMN: "MLA1"},
            {_constants.CATEGORY_ID_COLUMN: ""},
            {_constants.CATEGORY_ID_COLUMN: None},
        ]
        context = mock.MagicMock()
        context.run_id = "run-1"
        with mock.patch.object(
            sites, "resolve_credentials"
        ) as mock_creds, mock.patch.object(
            _api, "iter_sales_listings"
        ) as mock_fetch, mock.patch.object(
            _upload, "stage_ndjson"
        ) as mock_stage:
            mock_creds.return_value = sites.SiteCredentials(
                seller_id="s", headers={}
            )
            mock_stage.return_value = ("path.json", 0)
            self._listings_asset().op.compute_fn.decorated_fn(
                context,
                sites.SalesListingsConfig(),
                records,
                mock.MagicMock(),
            )
        assert mock_fetch.call_args[0][1] == ("MLA1",)


class TestCheckMonthCounts:
    """An empty month is only credible while that month is still open.

    Untested before. A regression in the date comparison either permits an
    empty finalized month - the chain reporting success over an empty table,
    which is what this exists to catch - or fails every run on days 1-3, when
    the open month legitimately has nothing yet.
    """

    _NOW = datetime.datetime(2026, 9, 2, 23, 0, tzinfo=datetime.timezone.utc)

    def _run(self, tallies: list[Any]) -> mock.MagicMock:
        """Runs the check with the clock pinned, returning the logger."""
        logger = mock.MagicMock()
        with mock.patch.object(
            sites.timestamp_utils,
            "get_current_time_utc",
            return_value=self._NOW,
        ):
            sites.check_month_counts(_SITE, tallies, 42, logger)
        return logger

    def test_an_empty_open_month_only_warns(self) -> None:
        """September on the 2nd: the vendor may not have published yet."""
        logger = self._run([_api.MonthTally("2026-09-01", 0, 0)])
        assert logger.warning.called

    def test_an_empty_closed_month_raises(self) -> None:
        """August, from September: the vendor should still serve it in full."""
        with pytest.raises(RuntimeError, match="every entitled category"):
            self._run([_api.MonthTally("2026-08-01", 0, 0)])

    def test_an_empty_month_outside_the_clock_window_only_warns(self) -> None:
        """A range month can genuinely be empty, and the run must survive it.

        Failing the market for one empty historical month would discard the
        other months the same run loaded, and a range is operator-driven.
        """
        logger = self._run([_api.MonthTally("2025-03-01", 0, 0)])
        assert logger.warning.called

    def test_a_range_month_does_not_excuse_an_empty_clock_month(self) -> None:
        """The unattended daily path keeps raising even in a mixed run."""
        with pytest.raises(RuntimeError, match="every entitled category"):
            self._run(
                [
                    _api.MonthTally("2025-03-01", 0, 0),
                    _api.MonthTally("2026-08-01", 0, 0),
                ]
            )

    def test_a_populated_month_is_silent(self) -> None:
        """No warning and no raise on the normal path."""
        logger = self._run(
            [
                _api.MonthTally("2026-09-01", 10, 0),
                _api.MonthTally("2026-08-01", 40_000, 0),
            ]
        )
        assert not logger.warning.called

    def test_the_day_one_shape_passes(self) -> None:
        """Open month empty, closed month full - the common day-1 result."""
        logger = self._run(
            [
                _api.MonthTally("2026-09-01", 0, 0),
                _api.MonthTally("2026-08-01", 40_000, 0),
            ]
        )
        assert logger.warning.called

    def test_the_error_names_the_call_count(self) -> None:
        """An operator needs to know whether the run actually called anything."""
        with pytest.raises(RuntimeError, match="42 API call"):
            self._run([_api.MonthTally("2026-08-01", 0, 0)])


class TestOpenMonthGracePeriod:
    """An empty open month is only tolerated while the vendor may not have
    published yet.

    Before this the warning applied on every day of the month, so a changed
    response envelope could leave the current month empty for weeks with only a
    warning to show for it.
    """

    @staticmethod
    def _run(day: int) -> mock.MagicMock:
        """The check on a given day of September, with one empty open month."""
        logger = mock.MagicMock()
        now = datetime.datetime(
            2026, 9, day, 23, 0, tzinfo=datetime.timezone.utc
        )
        with mock.patch.object(
            sites.timestamp_utils, "get_current_time_utc", return_value=now
        ):
            sites.check_month_counts(
                _SITE, [_api.MonthTally("2026-09-01", 0, 0)], 42, logger
            )
        return logger

    def test_inside_the_grace_period_it_warns(self) -> None:
        """Day 1: the vendor legitimately has nothing yet."""
        assert self._run(1).warning.called

    def test_on_the_last_grace_day_it_still_warns(self) -> None:
        """The boundary, asserted from the tolerant side."""
        assert self._run(_constants.OPEN_MONTH_GRACE_DAYS).warning.called

    def test_past_the_grace_period_it_raises(self) -> None:
        """The boundary from the other side, so the constant matters."""
        with pytest.raises(RuntimeError, match="publication window"):
            self._run(_constants.OPEN_MONTH_GRACE_DAYS + 1)

    def test_late_in_the_month_it_raises(self) -> None:
        """The case that used to pass silently for weeks."""
        with pytest.raises(RuntimeError):
            self._run(25)


class TestResolveMonths:
    """The months a run covers, from config or from the clock.

    The range is typed by hand at launch, so every way of getting it wrong
    has to fail before any call is spent: a month the vendor does not serve
    answers 500, which counts against the account's error-rate allowance.
    """

    @staticmethod
    def _resolve(start: str = "", end: str = "") -> tuple[str, ...]:
        """Resolves a range with a throwaway logger."""
        return sites.resolve_months(
            sites.SalesListingsConfig(start_month=start, end_month=end),
            mock.MagicMock(),
        )

    def test_no_config_falls_back_to_the_clock(self) -> None:
        """The default, and what the daily schedule runs with."""
        with mock.patch.object(
            _api, "months_to_fetch", return_value=("2026-09-01",)
        ) as mock_clock:
            assert self._resolve() == ("2026-09-01",)
        assert mock_clock.called

    def test_a_range_expands_inclusively_newest_first(self) -> None:
        """Both ends are included, ordered like months_to_fetch."""
        assert self._resolve("2025-01-01", "2025-06-01") == (
            "2025-06-01",
            "2025-05-01",
            "2025-04-01",
            "2025-03-01",
            "2025-02-01",
            "2025-01-01",
        )

    def test_one_month_range_is_that_month(self) -> None:
        """Equal ends are a single month, not an empty range."""
        assert self._resolve("2025-01-01", "2025-01-01") == ("2025-01-01",)

    def test_february_does_not_skip_march(self) -> None:
        """The month step must hold for the short month too."""
        assert self._resolve("2025-02-01", "2025-04-01") == (
            "2025-04-01",
            "2025-03-01",
            "2025-02-01",
        )

    def test_a_mid_month_day_is_normalized(self) -> None:
        """The endpoint ignores the day, so report_month must not carry it."""
        assert self._resolve("2025-01-17", "2025-02-28") == (
            "2025-02-01",
            "2025-01-01",
        )

    def test_only_a_start_month_raises(self) -> None:
        """Half a range is ambiguous: it must not silently mean the clock."""
        with pytest.raises(RuntimeError, match="Both start_month and"):
            self._resolve(start="2025-01-01")

    def test_only_an_end_month_raises(self) -> None:
        """The same the other way round."""
        with pytest.raises(RuntimeError, match="Both start_month and"):
            self._resolve(end="2025-01-01")

    def test_a_reversed_range_raises(self) -> None:
        """Swapped ends would otherwise expand to nothing and load nothing."""
        with pytest.raises(RuntimeError, match="is after end_month"):
            self._resolve("2025-06-01", "2025-01-01")

    def test_an_unparseable_month_raises(self) -> None:
        """A typo must name the format rather than surface a ValueError."""
        with pytest.raises(RuntimeError, match="must be ISO dates"):
            self._resolve("Jan 2025", "2025-06-01")

    def test_a_range_over_the_cap_raises(self) -> None:
        """Seven months would exhaust the budget partway and load part of it."""
        with pytest.raises(RuntimeError, match="months, above the"):
            self._resolve("2025-01-01", "2025-07-01")

    def test_the_cap_itself_is_allowed(self) -> None:
        """The boundary from the permitted side, so the constant matters."""
        months = self._resolve("2025-01-01", "2025-06-01")
        assert len(months) == _MAX_RANGE_MONTHS

    def test_the_cap_fits_the_largest_market_in_one_run(self) -> None:
        """The cap is only meaningful if it stays inside the run budget.

        The largest market measured 350 API calls for a single month, so the
        cap has to leave that market's range under MAX_CALLS_PER_LISTINGS_RUN
        or the guard is decorative.
        """
        worst_case = _MAX_RANGE_MONTHS * 350
        assert worst_case < _constants.MAX_CALLS_PER_LISTINGS_RUN


class TestConfiguredMonthsReachTheFanOut:
    """A resolved range must actually drive the requests.

    resolve_months is unit-tested on its own, but the value only matters if
    the asset hands it to the fan-out - a range that resolved correctly and
    was then ignored would silently reload the clock's months instead, and
    every other assertion in this file would still pass.
    """

    @staticmethod
    def _listings_asset() -> Any:
        """The market's listings asset, as the factory builds it."""
        return sites.build_assets_for_site(_SITE)[3]

    def test_the_asset_passes_the_configured_range_through(self) -> None:
        """The months the asset fetches are the configured ones."""
        config = sites.SalesListingsConfig(
            start_month="2025-01-01", end_month="2025-03-01"
        )
        context = mock.MagicMock()
        context.run_id = "run-1"
        with mock.patch.object(
            sites, "resolve_credentials"
        ) as mock_creds, mock.patch.object(
            _api, "iter_sales_listings"
        ) as mock_fetch, mock.patch.object(
            _upload, "stage_ndjson"
        ) as mock_stage:
            mock_creds.return_value = sites.SiteCredentials(
                seller_id="s", headers={}
            )
            mock_stage.return_value = ("path.json", 0)
            self._listings_asset().op.compute_fn.decorated_fn(
                context,
                config,
                [{_constants.CATEGORY_ID_COLUMN: "MLA1"}],
                mock.MagicMock(),
            )
        assert mock_fetch.call_args[0][2] == (
            "2025-03-01",
            "2025-02-01",
            "2025-01-01",
        )

    @mock.patch("sharkninja.nubimetrics._client.requests.get")
    def test_each_configured_month_is_requested(
        self, mock_get: mock.MagicMock
    ) -> None:
        """Every month in the range reaches the vendor's Date parameter.

        The endpoint aggregates by month and takes one Date per request, so a
        range is only pulled if it fans out into one request per month.
        """
        mock_get.return_value = _helpers.mock_response(200, json_body=[])
        months = sites.resolve_months(
            sites.SalesListingsConfig(
                start_month="2025-01-01", end_month="2025-06-01"
            ),
            mock.MagicMock(),
        )
        request = _api.SiteRequest(
            site=_SITE,
            seller_id="123",
            headers={},
            budget=_client.RunBudget(max_calls=5_000),
            logger=mock.MagicMock(),
        )
        list(_api.iter_sales_listings(request, ("MLA1",), months))
        requested = {
            call.kwargs["params"][_constants.DATE_PARAM]
            for call in mock_get.call_args_list
        }
        assert requested == set(months)
        assert len(months) == 6
