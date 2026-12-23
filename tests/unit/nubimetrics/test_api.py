"""Unit tests for sharkninja.nubimetrics._api: the Categories endpoint.

Month normalization, entitlement parsing, casing tolerance and drift. The
listings fan-out is covered in test_api_listings.py.
"""

import datetime
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.nubimetrics import _api, _client, _constants

from ._helpers import SITE, mock_response, site_request


class TestSiteRequest:
    """The bundle every call in a run shares."""

    def test_repr_withholds_the_credentials(self) -> None:
        """Formatting a request must not put the auth headers in a log."""
        request = site_request(
            headers={
                _constants.X_TOKEN_HEADER: "token-value",
                _constants.SUBSCRIPTION_KEY_HEADER: "key-value",
            },
            seller_id="1234567890123456",
        )
        rendered = f"{request}"
        assert "token-value" not in rendered
        assert "key-value" not in rendered
        assert "1234567890123456" not in rendered
        assert SITE.site_id in rendered

    def test_redaction_holds_inside_a_container(self) -> None:
        """Nested in a structure it must redact too - containers use repr."""
        request = site_request(
            headers={_constants.X_TOKEN_HEADER: "token-value"}
        )
        assert "token-value" not in repr([request])
        assert "token-value" not in str({"request": request})


class TestMonthStart:
    """Date normalization for the endpoint's monthly Date parameter."""

    @pytest.mark.parametrize(
        "given,expected",
        [
            ("2026-08-01", "2026-08-01"),
            ("2026-08-17", "2026-08-01"),
            ("2026-12-31", "2026-12-01"),
        ],
    )
    def test_normalizes_to_day_one(self, given: str, expected: str) -> None:
        """The day component is discarded, as the endpoint ignores it."""
        assert _api.month_start(given) == expected


class TestFetchCategories:
    """Reading the entitlement endpoint."""

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_returns_the_categories_array(self, mock_get: MagicMock) -> None:
        """The documented envelope is unwrapped."""
        mock_get.return_value = mock_response(
            200,
            json_body={
                "categories": [
                    {"categoryId": "MLA4337", "categoryName": "A"},
                    {"categoryId": "MLA4340", "categoryName": "B"},
                ]
            },
        )
        categories = _api.fetch_categories(
            site_request(_client.RunBudget(max_calls=1_000), MagicMock())
        )
        assert len(categories) == 2

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_sends_seller_and_site_as_query_params(
        self, mock_get: MagicMock
    ) -> None:
        """Both documented query parameters are present."""
        mock_get.return_value = mock_response(
            200, json_body={"categories": []}
        )
        _api.fetch_categories(
            site_request(
                _client.RunBudget(max_calls=1_000),
                MagicMock(),
                seller_id="1234567890123456",
            )
        )
        params = mock_get.call_args.kwargs["params"]
        assert params[_constants.SELLER_ID_PARAM] == "1234567890123456"
        assert params[_constants.SITE_ID_PARAM] == SITE.site_id

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_null_categories_reads_as_empty(self, mock_get: MagicMock) -> None:
        """An explicit null coalesces to an empty list, not a crash."""
        mock_get.return_value = mock_response(
            200, json_body={"categories": None}
        )
        assert (
            _api.fetch_categories(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock())
            )
            == []
        )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_array_body_raises(self, mock_get: MagicMock) -> None:
        """This endpoint documents an object; an array is a real surprise."""
        mock_get.return_value = mock_response(200, json_body=[])
        with pytest.raises(RuntimeError, match="not the documented object"):
            _api.fetch_categories(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock())
            )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_non_array_categories_raises(self, mock_get: MagicMock) -> None:
        """A scalar where the array belongs is reported, not ignored."""
        mock_get.return_value = mock_response(
            200, json_body={"categories": "nope"}
        )
        with pytest.raises(RuntimeError, match="non-array"):
            _api.fetch_categories(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock())
            )


class TestCategoryIds:
    """Pulling ids out of an entitlement response."""

    def test_extracts_ids(self) -> None:
        """Ids come back in order."""
        assert _api.category_ids(
            [{"categoryId": "MLA1"}, {"categoryId": "MLA2"}]
        ) == ("MLA1", "MLA2")

    def test_drops_blank_and_missing_ids(self) -> None:
        """A blank id would produce a request the vendor rejects."""
        assert _api.category_ids(
            [{"categoryId": "MLA1"}, {"categoryId": ""}, {"name": "x"}]
        ) == ("MLA1",)


class TestCheckCategoryDrift:
    """Validating live entitlements against the purchased list.

    This is the check GDPM-10195 asks for: the subscribed categories
    validated against a live API response.
    """

    def test_exact_match_reports_no_drift(self) -> None:
        """The configured 16 ids matching live is the expected case."""
        drift = _api.check_category_drift(
            site_request(logger=MagicMock()), SITE.expected_category_ids
        )
        assert drift.matches
        assert drift.live_count == len(SITE.expected_category_ids)
        assert "matching config" in drift.summary()

    def test_missing_category_is_reported_not_raised(self) -> None:
        """A lost entitlement is news, since the vendor allows changes."""
        live = SITE.expected_category_ids[:-1]
        drift = _api.check_category_drift(
            site_request(logger=MagicMock()), live
        )
        assert not drift.matches
        assert drift.missing == (SITE.expected_category_ids[-1],)
        assert "missing" in drift.summary()

    def test_unexpected_category_is_reported(self) -> None:
        """A newly purchased category shows up as unexpected."""
        live = SITE.expected_category_ids + ("MLA999999",)
        drift = _api.check_category_drift(
            site_request(logger=MagicMock()), live
        )
        assert drift.unexpected == ("MLA999999",)
        assert "unexpected" in drift.summary()

    def test_drift_warns(self) -> None:
        """Drift reaches the log, so a run does not change scope silently."""
        logger = MagicMock()
        _api.check_category_drift(
            site_request(logger=logger), SITE.expected_category_ids[:-1]
        )
        logger.warning.assert_called_once()

    def test_empty_live_list_raises(self) -> None:
        """Nothing to pull must fail rather than report an empty success."""
        with pytest.raises(RuntimeError, match="no usable"):
            _api.check_category_drift(site_request(logger=MagicMock()), ())


class TestToCategoryRecords:
    """Normalizing entitlements into loadable records."""

    def test_shapes_records_for_the_copy(self) -> None:
        """Every column the COPY reads is present."""
        records = _api.to_category_records(
            SITE, [{"categoryId": "MLA1", "categoryName": "Name"}]
        )
        record = records[0]
        assert record[_constants.SITE_ID_COLUMN] == SITE.site_id
        assert record[_constants.CATEGORY_ID_COLUMN] == "MLA1"
        assert record[_constants.CATEGORY_NAME_COLUMN] == "Name"
        assert record[_constants.DATA_COLUMN] == {
            "categoryId": "MLA1",
            "categoryName": "Name",
        }
        assert record[_constants.RETRIEVED_AT_KEY]

    def test_shares_one_retrieved_at(self) -> None:
        """One timestamp per run, so it also identifies the run."""
        records = _api.to_category_records(
            SITE, [{"categoryId": "A"}, {"categoryId": "B"}]
        )
        assert (
            records[0][_constants.RETRIEVED_AT_KEY]
            == records[1][_constants.RETRIEVED_AT_KEY]
        )


class TestCategoriesCasing:
    """The entitlement response is read under more than one casing.

    The service is a .NET application behind Azure API Management, whose
    default serializer emits PascalCase. Reading only camelCase would yield no
    categories and the resulting error would blame the credentials for what is
    a key-casing problem - the likeliest first-run failure, since nothing has
    run live yet.
    """

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_pascal_case_body_is_read(self, mock_get: MagicMock) -> None:
        """A PascalCase envelope yields the same categories."""
        mock_get.return_value = mock_response(
            200,
            json_body={
                "Categories": [
                    {"CategoryId": "MLA4337", "CategoryName": "A"},
                ]
            },
        )
        categories = _api.fetch_categories(
            site_request(_client.RunBudget(max_calls=1_000), MagicMock())
        )
        assert _api.category_ids(categories) == ("MLA4337",)

    def test_pascal_case_ids_are_extracted(self) -> None:
        """category_ids reads either casing."""
        assert _api.category_ids([{"CategoryId": "MLA1"}]) == ("MLA1",)

    def test_pascal_case_records_are_shaped(self) -> None:
        """The records handed to the COPY carry the id and name either way."""
        records = _api.to_category_records(
            SITE, [{"CategoryId": "MLA1", "CategoryName": "Name"}]
        )
        assert records[0][_constants.CATEGORY_ID_COLUMN] == "MLA1"
        assert records[0][_constants.CATEGORY_NAME_COLUMN] == "Name"

    def test_empty_result_error_points_at_casing_first(self) -> None:
        """The message must not send the operator after the credentials."""
        with pytest.raises(RuntimeError) as excinfo:
            _api.check_category_drift(site_request(logger=MagicMock()), ())
        assert "casing" in str(excinfo.value)


class TestEveryCategoryFieldIsCaptured:
    """No field the vendor sends may exist only inside json_data.

    originalName was typed late: it matches categoryName in every row observed,
    which is exactly the reasoning that would have dropped it - today's sample
    matching is not evidence about tomorrow's. pathFromRoot was given its own
    VARIANT column for symmetry with the listings table, which does the same
    for period rather than leaving it reachable only through json_data.
    """

    _LIVE_CATEGORY = {
        "categoryId": "MCO115340",
        "categoryName": "Aspiradoras",
        "originalName": "Aspiradoras",
        "pathFromRoot": [
            {
                "id": "MCO5726",
                "name": "Electrodomésticos",
                "originalName": "Electrodomésticos",
            },
            {
                "id": "MCO115340",
                "name": "Aspiradoras",
                "originalName": "Aspiradoras",
            },
        ],
    }

    def test_every_live_field_has_a_record_key(self) -> None:
        """The check that would have caught originalName being dropped."""
        record = _api.to_category_records(SITE, [self._LIVE_CATEGORY])[0]
        mapped = {
            _constants.CATEGORY_ID_COLUMN: "categoryId",
            _constants.CATEGORY_NAME_COLUMN: "categoryName",
            _constants.ORIGINAL_NAME_COLUMN: "originalName",
            _constants.PATH_FROM_ROOT_COLUMN: "pathFromRoot",
        }
        covered = set(mapped.values())
        assert set(self._LIVE_CATEGORY) == covered, (
            "a vendor field is not typed into a column; it would live only "
            "inside json_data"
        )
        for column in mapped:
            # Present and non-empty for this fixture; [] would also be a
            # legitimate value for the array column, hence the second arm.
            assert record[column] or record[column] == []

    def test_original_name_is_carried_separately(self) -> None:
        """Not derived from category_name, even when they are equal."""
        record = _api.to_category_records(
            SITE,
            [{"categoryId": "X", "categoryName": "A", "originalName": "B"}],
        )[0]
        assert record[_constants.CATEGORY_NAME_COLUMN] == "A"
        assert record[_constants.ORIGINAL_NAME_COLUMN] == "B"

    def test_path_from_root_keeps_its_shape(self) -> None:
        """Stored as the array the vendor sent, not flattened or stringified."""
        record = _api.to_category_records(SITE, [self._LIVE_CATEGORY])[0]
        path = record[_constants.PATH_FROM_ROOT_COLUMN]
        assert isinstance(path, list)
        assert path[0]["id"] == "MCO5726"
        assert path[-1]["id"] == "MCO115340"

    def test_missing_original_name_is_empty_not_none(self) -> None:
        """An absent field must not load as the string None."""
        record = _api.to_category_records(
            SITE, [{"categoryId": "X", "categoryName": "A"}]
        )[0]
        assert record[_constants.ORIGINAL_NAME_COLUMN] == ""

    def test_pascal_case_variants_are_read(self) -> None:
        """Both new fields get the same casing tolerance as the rest."""
        record = _api.to_category_records(
            SITE,
            [
                {
                    "CategoryId": "X",
                    "CategoryName": "A",
                    "OriginalName": "B",
                    "PathFromRoot": [{"id": "Y"}],
                }
            ],
        )[0]
        assert record[_constants.ORIGINAL_NAME_COLUMN] == "B"
        assert record[_constants.PATH_FROM_ROOT_COLUMN] == [{"id": "Y"}]

    def test_json_data_still_holds_the_whole_payload(self) -> None:
        """Typed columns do not replace the raw audit trail."""
        record = _api.to_category_records(SITE, [self._LIVE_CATEGORY])[0]
        assert record[_constants.DATA_COLUMN] == self._LIVE_CATEGORY


class TestMonthsToFetch:
    """The single place that decides which months a run covers.

    Nothing else may choose a month, so a regression here either requests one
    the vendor cannot serve or silently drops the lookback. It had no direct
    coverage at all.
    """

    def test_a_mid_month_day_fetches_only_that_month(self) -> None:
        """Day 4 onward: the lookback lands in the same month."""
        assert _api.months_to_fetch(datetime.date(2026, 8, 4)) == (
            "2026-08-01",
        )

    def test_day_three_still_reaches_the_previous_month(self) -> None:
        """The last day the lookback crosses the boundary."""
        assert _api.months_to_fetch(datetime.date(2026, 8, 3)) == (
            "2026-08-01",
            "2026-07-01",
        )

    def test_day_four_is_the_first_day_it_does_not(self) -> None:
        """Pins the boundary from the other side, so LOOKBACK_DAYS matters."""
        assert len(_api.months_to_fetch(datetime.date(2026, 8, 4))) == 1
        assert len(_api.months_to_fetch(datetime.date(2026, 8, 3))) == 2

    def test_day_one_reaches_the_previous_month(self) -> None:
        """The case the lookback exists for."""
        assert _api.months_to_fetch(datetime.date(2026, 8, 1)) == (
            "2026-08-01",
            "2026-07-01",
        )

    def test_january_rolls_the_year_back(self) -> None:
        """December of the previous year, not month zero."""
        assert _api.months_to_fetch(datetime.date(2026, 1, 2)) == (
            "2026-01-01",
            "2025-12-01",
        )

    def test_months_are_newest_first(self) -> None:
        """Order is deliberate: the open month is fetched before the closed one."""
        months = _api.months_to_fetch(datetime.date(2026, 8, 1))
        assert months == tuple(sorted(months, reverse=True))

    def test_a_month_is_never_repeated(self) -> None:
        """Both dates landing in one month must collapse to a single entry."""
        months = _api.months_to_fetch(datetime.date(2026, 8, 20))
        assert len(months) == len(set(months))

    def test_every_month_is_normalized_to_the_first(self) -> None:
        """The vendor aggregates by month and ignores the day."""
        for month in _api.months_to_fetch(datetime.date(2026, 8, 2)):
            assert month.endswith("-01")

    def test_the_default_uses_the_utc_clock(self) -> None:
        """Production passes no date, so the default path must work."""
        with mock.patch.object(
            _api.timestamp_utils, "get_current_time_utc"
        ) as mock_now:
            mock_now.return_value = datetime.datetime(
                2026, 8, 2, 23, 0, tzinfo=datetime.timezone.utc
            )
            assert _api.months_to_fetch() == ("2026-08-01", "2026-07-01")
        assert mock_now.called

    def test_no_month_is_older_than_the_previous_one(self) -> None:
        """The vendor serves only two months; asking for a third is a 500.

        Swept across a whole year of dates so an off-by-one in the arithmetic
        cannot hide on a day nobody tested.
        """
        for ordinal in range(
            datetime.date(2026, 1, 1).toordinal(),
            datetime.date(2026, 12, 31).toordinal() + 1,
        ):
            today = datetime.date.fromordinal(ordinal)
            current = today.replace(day=1)
            previous = (current - datetime.timedelta(days=1)).replace(day=1)
            allowed = {
                current.strftime(_constants.DATE_FORMAT),
                previous.strftime(_constants.DATE_FORMAT),
            }
            assert set(_api.months_to_fetch(today)) <= allowed, today
