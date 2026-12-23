"""Unit tests for sharkninja.nubimetrics._constants.

The configured markets: how many, their category entitlements, the credential
variable names they derive, and that the per-run call budgets leave headroom
under the vendor's daily cap.
"""

import pytest

from sharkninja.nubimetrics import _constants


class TestSiteConfiguration:
    """The configured markets themselves."""

    def test_five_markets(self) -> None:
        """The five Mercado Libre sites SharkNinja subscribes to."""
        assert len(_constants.SITES) == 5

    def test_each_market_has_sixteen_expected_categories(self) -> None:
        """GDPM-10195 names 16 subscribed categories per market."""
        for site in _constants.SITES:
            assert len(site.expected_category_ids) == 16

    def test_category_ids_are_prefixed_by_their_site(self) -> None:
        """A category id belongs to one site; a mismatch is a config error."""
        for site in _constants.SITES:
            for category_id in site.expected_category_ids:
                assert category_id.startswith(site.site_id)

    def test_env_var_names_follow_the_convention(self) -> None:
        """NUBIMETRICS_{COUNTRY}_{CREDENTIAL}, matching the prod secrets.

        Keyed on the country, not the site code: the deployment already holds
        NUBIMETRICS_ARGENTINA_X_TOKEN, so deriving these from site_id would
        have every market fail credential resolution on the first tick.
        """
        for site in _constants.SITES:
            country = site.country.upper()
            assert site.seller_id_env_var == f"NUBIMETRICS_{country}_SELLER_ID"
            assert site.x_token_env_var == f"NUBIMETRICS_{country}_X_TOKEN"
            assert (
                site.subscription_key_env_var
                == f"NUBIMETRICS_{country}_SUBSCRIPTION_KEY"
            )

    def test_the_exact_names_the_deployment_holds(self) -> None:
        """The 15 literal names the deployment holds.

        The property above only proves the names are derived consistently; it
        would still pass if country changed. These are what prod actually has.
        """
        assert {site.x_token_env_var for site in _constants.SITES} == {
            "NUBIMETRICS_ARGENTINA_X_TOKEN",
            "NUBIMETRICS_BRAZIL_X_TOKEN",
            "NUBIMETRICS_CHILE_X_TOKEN",
            "NUBIMETRICS_COLOMBIA_X_TOKEN",
            "NUBIMETRICS_MEXICO_X_TOKEN",
        }

    def test_no_env_var_name_carries_a_site_code(self) -> None:
        """The site code belongs in asset names, not variable names."""
        for site in _constants.SITES:
            for name in (
                site.seller_id_env_var,
                site.x_token_env_var,
                site.subscription_key_env_var,
            ):
                assert site.site_id not in name

    def test_asset_prefix_still_uses_the_site_code(self) -> None:
        """The split is deliberate: assets by site code, secrets by country."""
        for site in _constants.SITES:
            assert site.asset_prefix == site.site_id.lower()

    def test_no_duplicate_categories_within_a_market(self) -> None:
        """A repeated id would double the calls for no extra data."""
        for site in _constants.SITES:
            assert len(site.expected_category_ids) == len(
                set(site.expected_category_ids)
            )

    def test_budgets_leave_headroom_under_the_daily_cap(self) -> None:
        """Five markets must not be budgeted at the whole account limit.

        Retries spend quota too, and an ad-hoc materialization has to be able
        to run the same day without pushing the account over - exceeding the
        vendor's cap earns a 403, the same status the IP allowlist returns.
        """
        per_market = (
            _constants.MAX_CALLS_PER_LISTINGS_RUN
            + _constants.MAX_CALLS_PER_CATEGORIES_RUN
        )
        committed = per_market * len(_constants.SITES)
        assert committed < _constants.MAX_DAILY_API_CALLS
        # A meaningful margin, not merely one call short.
        assert committed <= _constants.MAX_DAILY_API_CALLS * 0.9

    def test_stage_names_are_per_market(self) -> None:
        """A shared stage name would let one market drop another's stage.

        create_stage_from_env_vars issues CREATE OR REPLACE STAGE, and the
        markets run only minutes apart while a load can take far longer.
        """
        categories = {
            _constants.categories_stage(site.site_id)
            for site in _constants.SITES
        }
        listings = {
            _constants.sales_listings_stage(site.site_id)
            for site in _constants.SITES
        }
        buffers = {
            _constants.sales_listings_load_buffer_table(site.site_id)
            for site in _constants.SITES
        }
        assert len(categories) == len(_constants.SITES)
        assert len(listings) == len(_constants.SITES)
        assert len(buffers) == len(_constants.SITES)
        assert not categories & listings


class TestSiteConfigRejectsAMismatchedPair:
    """The site code and country must belong together.

    Deriving the credential names from country stops a caller supplying them
    directly, but alone it does not bind the country to the site code. A
    mismatched pair would have sent one market's credentials to another
    market's site, where the vendor validates the seller id against the token
    and answers 400 - a confusing failure a long way from its cause.
    """

    def test_a_mismatched_country_raises(self) -> None:
        """The pair this guards: a real site code with the wrong country."""
        with pytest.raises(ValueError, match="MLA is Argentina"):
            _constants.SiteConfig("MLA", "Brazil", ())

    def test_an_unknown_site_code_raises(self) -> None:
        """A typo in the code cannot fall through to a derived name."""
        with pytest.raises(
            ValueError, match="Unknown Mercado Libre site code"
        ):
            _constants.SiteConfig("MLX", "Argentina", ())

    def test_the_configured_markets_all_construct(self) -> None:
        """The guard must not reject the five real markets."""
        assert len(_constants.SITES) == 5

    def test_every_configured_market_matches_the_canonical_map(self) -> None:
        """SITES and SITE_COUNTRIES cannot drift apart."""
        assert {site.site_id: site.country for site in _constants.SITES} == (
            _constants.SITE_COUNTRIES
        )
