"""Unit tests for sharkninja.nubimetrics._api: streaming and concurrency.

That records are streamed rather than accumulated, that truncation is never
silent, that the worker pool is bounded, and that an abandoned consumer cannot
hang it. The fetch behaviour itself is in test_api_listings.py.
"""

import concurrent.futures
import threading
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from sharkninja.nubimetrics import _api, _client, _constants

# Imported by name rather than reached through _api: these tests drive the
# pool directly, because going through iter_sales_listings would mock away
# the very concurrency behaviour under test.
from sharkninja.nubimetrics._api import _stream_from_pool

from ._helpers import SITE, mock_response, site_request


class TestPagingIsTrulyStreamed:
    """Pages must not accumulate inside a category either.

    An earlier version made the outer fan-out a generator but had the
    per-category fetch return a list, so up to MAX_PAGES_PER_CATEGORY x
    PAGE_SIZE = 150,000 listing dicts were held at once - which defeated the
    whole reason for fusing the fetch and the S3 write into one asset.
    """

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_second_page_is_not_fetched_until_first_is_consumed(
        self, mock_get: MagicMock
    ) -> None:
        """Consuming one page's records must not pull the next page."""
        mock_get.side_effect = [
            mock_response(
                200,
                headers={"ContinuationToken": "p2"},
                json_body=[{"id": "1"}, {"id": "2"}],
            ),
            mock_response(200, json_body=[{"id": "3"}]),
        ]
        records = _api.iter_sales_listings(
            site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
            ("MLA1",),
            ("2026-08-01",),
        )
        next(records)
        assert mock_get.call_count == 1
        next(records)
        # Still on page one's records; page two must not have been requested.
        assert mock_get.call_count == 1
        next(records)
        assert mock_get.call_count == 2


class TestTruncationSignals:
    """A missed continuation token must never pass silently.

    extract_page reports the vendor's own more-pages flag rather than folding
    it into the token, so a definite truncation and a suspected one are
    distinguishable - and a category whose count is an exact multiple of the
    page size does not cry wolf.
    """

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_has_more_true_without_a_token_fails(
        self, mock_get: MagicMock
    ) -> None:
        """The vendor says there is more and we cannot page: definite."""
        mock_get.return_value = mock_response(
            200, json_body={"listings": [{"id": "1"}], "hasMoreResults": True}
        )
        with pytest.raises(RuntimeError, match="TRUNCATED"):
            list(
                _api.iter_sales_listings(
                    site_request(
                        _client.RunBudget(max_calls=1_000), MagicMock()
                    ),
                    ("MLA1",),
                    ("2026-08-01",),
                )
            )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_has_more_false_at_an_exact_page_multiple_is_quiet(
        self, mock_get: MagicMock
    ) -> None:
        """A full page the vendor calls the last one is not suspicious."""
        mock_get.return_value = mock_response(
            200,
            json_body={
                "listings": [
                    {"id": str(i)} for i in range(_constants.PAGE_SIZE)
                ],
                "hasMoreResults": False,
            },
        )
        logger = MagicMock()
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), logger),
                ("MLA1",),
                ("2026-08-01",),
            )
        )
        assert not logger.warning.call_args_list
        assert not logger.error.call_args_list

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_full_page_with_no_flag_is_a_warning_not_an_error(
        self, mock_get: MagicMock
    ) -> None:
        """Unknown state: likely truncated, but an exact multiple looks alike."""
        mock_get.return_value = mock_response(
            200,
            json_body=[{"id": str(i)} for i in range(_constants.PAGE_SIZE)],
        )
        logger = MagicMock()
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), logger),
                ("MLA1",),
                ("2026-08-01",),
            )
        )
        assert any(
            "likely TRUNCATED" in str(call)
            for call in logger.warning.call_args_list
        )
        assert not logger.error.call_args_list

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_small_sample_is_judged_only_on_being_wholly_blank(
        self, mock_get: MagicMock
    ) -> None:
        """One blank of three is 33% but says nothing about the schema.

        Below one page's worth of listings only an entirely blank result counts
        as systemic, so a small category with one sloppy row still loads.
        """
        mock_get.return_value = mock_response(
            200,
            json_body=[
                {"id": "a"},
                {"id": None},  # type: ignore[dict-item]
                {"id": "b"},
            ],
        )
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA1",),
                ("2026-08-01",),
            )
        )
        assert len(records) == 2


class TestAbandonedConsumer:
    """The pool must not hang when the consumer stops iterating.

    Workers block in ``put`` once the bounded queue is full. If the consumer
    goes away - an exception downstream, or Dagster terminating the step - and
    the pool is exited with ``wait=True``, nothing drains the queue and the
    process hangs forever holding its concurrency slot. Reproduced before the
    fix: the run had to be killed with SIGTERM.
    """

    @staticmethod
    def _task(put: Any) -> str:
        for index in range(5_000):
            put({"index": index})
        return "done"

    def test_abandoning_the_generator_does_not_hang(self) -> None:
        """The whole point: this test timing out IS the bug."""
        finished = threading.Event()

        def consume() -> None:
            records = _stream_from_pool(
                [self._task] * 4, max_workers=4, queue_size=10
            )
            try:
                for count, _record in enumerate(records):
                    if count == 3:
                        raise RuntimeError("consumer gives up")
            except RuntimeError:
                pass
            # close() explicitly, BEFORE signalling: the cleanup under test
            # lives in the generator's finally, which otherwise runs at
            # garbage-collection time - after the event is set. An earlier
            # version signalled first, so a deadlocked cleanup still passed.
            records.close()
            finished.set()

        worker = threading.Thread(target=consume, daemon=True)
        worker.start()
        worker.join(timeout=20)
        assert finished.is_set(), "the pool did not shut down; it deadlocked"
        assert not worker.is_alive(), "the consumer thread never returned"

    def test_a_submit_failure_still_closes_the_queue(self) -> None:
        """The sentinel must be enqueued even if submitting the tasks fails.

        A constrained container can make pool.submit raise ("can't start new
        thread"). Without the finally in collect(), the daemon thread died
        before enqueueing the sentinel and the consumer blocked on an untimed
        queue.get forever - a step that hung silently rather than failing.
        """
        finished = threading.Event()
        raised: list[RuntimeError] = []

        def consume() -> None:
            # Patched on the class in concurrent.futures itself, since _api
            # now qualifies the module rather than importing the name.
            with patch.object(
                concurrent.futures.ThreadPoolExecutor,
                "submit",
                side_effect=RuntimeError("can't start new thread"),
            ):
                try:
                    list(
                        _stream_from_pool(
                            [self._task], max_workers=1, queue_size=10
                        )
                    )
                except RuntimeError as error:
                    raised.append(error)
            finished.set()

        worker = threading.Thread(target=consume, daemon=True)
        worker.start()
        worker.join(timeout=20)
        assert finished.is_set(), "the generator never returned; it deadlocked"
        assert raised and "can't start new thread" in str(raised[0])

    def test_a_consumed_stream_still_returns_results(self) -> None:
        """The fix must not break the normal path."""
        records = list(
            _stream_from_pool([self._task], max_workers=1, queue_size=10)
        )
        assert records[-1] == ["done"]
        assert len(records) == 5_001

    def test_a_failing_task_raises_on_the_consumer_side(self) -> None:
        """A worker failure must surface, not truncate the stream silently."""

        def boom(put: Any) -> str:
            put({"index": 0})
            raise ValueError("worker exploded")

        with pytest.raises(ValueError, match="worker exploded"):
            list(_stream_from_pool([boom], max_workers=1, queue_size=10))


class TestDuplicateCategoryIds:
    """A repeated category id must not be fetched twice.

    A duplicate would double the pages and the budget for one category, have
    two workers write rows for the same MERGE key with independently
    restarting ordinals, and make the drift report contradict itself - the
    comparison is by set while the count reported is the list length.
    """

    def test_duplicates_are_dropped(self) -> None:
        """One id per category, however often the vendor repeats it."""
        assert _api.category_ids(
            [
                {"categoryId": "MLA1"},
                {"categoryId": "MLA2"},
                {"categoryId": "MLA1"},
            ]
        ) == ("MLA1", "MLA2")

    def test_order_is_preserved(self) -> None:
        """dict.fromkeys, not a set: the fan-out follows vendor order."""
        assert _api.category_ids(
            [{"categoryId": f"MLA{i}"} for i in (3, 1, 2, 1)]
        ) == ("MLA3", "MLA1", "MLA2")

    def test_drift_no_longer_contradicts_itself(self) -> None:
        """A repeat used to report "17 categories, matching config"."""
        repeated = list(SITE.expected_category_ids) + [
            SITE.expected_category_ids[0]
        ]
        deduped = _api.category_ids([{"categoryId": cid} for cid in repeated])
        drift = _api.check_category_drift(
            site_request(logger=MagicMock()), deduped
        )
        assert drift.matches
        assert drift.live_count == len(SITE.expected_category_ids)

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_repeat_is_fetched_once(self, mock_get: MagicMock) -> None:
        """Otherwise it costs double the pages and the budget."""
        mock_get.return_value = mock_response(200, json_body=[{"id": "1"}])
        ids = _api.category_ids(
            [{"categoryId": "MLA1"}, {"categoryId": "MLA1"}]
        )
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ids,
                ("2026-08-01",),
            )
        )
        assert mock_get.call_count == 1


class TestNoDataMidPagination:
    """A 404 answering a continuation is a rejected token, not an empty month.

    The bug this pins: the 404 branch broke out of the page loop wherever it
    landed, so a token rejected on page 12 of 44 ended the category with a
    partial month. record_attempt deliberately excludes 404 from the error
    tally, check_month_counts only catches a wholly empty month, and nothing
    downstream compares page counts - so the run reported success on roughly a
    quarter of the listings. Logging it was not enough, since an error log
    does not fail a Dagster step: it now raises.
    """

    _BODY = {"Code": 404, "Message": "Not found data: Month: {0}"}

    @staticmethod
    def _first_page_then_404() -> Any:
        """A good first page handing out a token, then a 404 on page two."""
        pages = [
            mock_response(
                200,
                json_body={
                    "results": [{"id": "L1"}],
                    "hasMoreResults": True,
                    "continuationToken": "tok",
                },
            ),
            mock_response(404, json_body=TestNoDataMidPagination._BODY),
        ]

        def side_effect(_url: str, **_kwargs: Any) -> MagicMock:
            return pages.pop(0) if len(pages) > 1 else pages[0]

        return side_effect

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_it_fails_the_asset(self, mock_get: MagicMock) -> None:
        """A rejected token must fail, not log and carry on."""
        mock_get.side_effect = self._first_page_then_404()
        with pytest.raises(RuntimeError, match="TRUNCATED"):
            list(
                _api.iter_sales_listings(
                    site_request(
                        _client.RunBudget(max_calls=1_000), MagicMock()
                    ),
                    ("MLA1",),
                    ("2026-08-01",),
                )
            )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_the_partial_month_does_not_reach_the_caller(
        self, mock_get: MagicMock
    ) -> None:
        """The rows fetched before the rejection must not be loadable.

        stage_ndjson writes to a temp file and only uploads once the iterable
        is exhausted, so a raise part-way leaves no S3 object and therefore no
        COPY - but only if the generator raises rather than returning short.
        """
        mock_get.side_effect = self._first_page_then_404()
        records: list[dict[str, Any]] = []
        with pytest.raises(RuntimeError, match="TRUNCATED"):
            for record in _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA1",),
                ("2026-08-01",),
            ):
                records.append(record)
        assert len(records) < 2

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_first_page_404_stays_quiet(self, mock_get: MagicMock) -> None:
        """The distinction is the token, so the empty-month case is unchanged.

        Without this the fix would trade one silent truncation for an error on
        every category of the open month on days 1-3.
        """
        mock_get.return_value = mock_response(404, json_body=self._BODY)
        logger = MagicMock()
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), logger),
                ("MLA1",),
                ("2026-09-01",),
            )
        )
        assert not logger.error.call_args_list


class TestEmptyPageAfterAContinuation:
    """An unreadable page body must not end a category in silence.

    extract_page returns Page([], None, None) for a body it cannot parse -
    HTML from the gateway, say - which clears the token and the more-flag
    together. Mid-pagination that lands in the empty-records branch with
    nothing left to prove truncation, so the category ended quietly. Having
    sent a continuation token is the evidence: the vendor did not consider the
    category finished.
    """

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_an_unreadable_second_page_raises(
        self, mock_get: MagicMock
    ) -> None:
        """An unparseable body fails the market rather than truncating it.

        This used to be read as an empty page, which mid-pagination looked like
        a clean end. extract_page now raises NubimetricsProtocolError, so the
        step fails and the run can be retried instead of loading a partial
        month and reporting success.
        """
        pages = [
            mock_response(
                200,
                json_body={
                    "results": [{"id": "L1"}],
                    "hasMoreResults": True,
                    "continuationToken": "tok",
                },
            ),
            mock_response(200, raise_on_json=True),
        ]

        def side_effect(_url: str, **_kwargs: Any) -> MagicMock:
            return pages.pop(0) if len(pages) > 1 else pages[0]

        mock_get.side_effect = side_effect
        with pytest.raises(_client.NubimetricsProtocolError):
            list(
                _api.iter_sales_listings(
                    site_request(
                        _client.RunBudget(max_calls=1_000), MagicMock()
                    ),
                    ("MLA1",),
                    ("2026-08-01",),
                )
            )

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_genuinely_empty_category_stays_quiet(
        self, mock_get: MagicMock
    ) -> None:
        """No token was ever sent, so there is nothing to be suspicious of."""
        mock_get.return_value = mock_response(
            200, json_body={"results": [], "hasMoreResults": False}
        )
        logger = MagicMock()
        list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), logger),
                ("MLA1",),
                ("2026-08-01",),
            )
        )
        assert not logger.warning.call_args_list
        assert not logger.error.call_args_list


class TestNoDataMonth:
    """The vendor answers a month it holds no data for with 404.

    Body: {"Code":404,"Message":"Not found data: Month: {0}"} - their own
    unformatted placeholder. Observed live 2026-09-01, where September 404'd on
    every category while August returned 200 with data for the same one.

    Two failures this caused before it was handled: the HTTPError killed the
    step, and the 404s counted toward the 5% error budget - on the first days
    of a month that is roughly 10%, which would have failed every run inside
    the lookback window.
    """

    _BODY = {"Code": 404, "Message": "Not found data: Month: {0}"}

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_a_no_data_month_yields_no_records(
        self, mock_get: MagicMock
    ) -> None:
        """Empty, not an exception."""
        mock_get.return_value = mock_response(404, json_body=self._BODY)
        records = list(
            _api.iter_sales_listings(
                site_request(_client.RunBudget(max_calls=1_000), MagicMock()),
                ("MLA1",),
                ("2026-09-01",),
            )
        )
        assert not records

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_it_does_not_count_as_an_error_response(
        self, mock_get: MagicMock
    ) -> None:
        """The guard that would otherwise fail every day-1 run."""
        mock_get.return_value = mock_response(404, json_body=self._BODY)
        budget = _client.RunBudget(max_calls=1_000)
        with patch.object(_constants, "MIN_REQUEST_INTERVAL_SECONDS", 0.0):
            list(
                _api.iter_sales_listings(
                    site_request(budget, MagicMock()),
                    tuple(f"MLA{index}" for index in range(16)),
                    ("2026-09-01",),
                )
            )
        assert budget.calls_made == 16
        assert budget.error_responses == 0
        assert budget.error_rate == 0.0

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_the_day_one_shape_loads_the_closed_month(
        self, mock_get: MagicMock
    ) -> None:
        """Open month 404s, closed month has data: both in one run."""

        def side_effect(_url: str, **kwargs: Any) -> MagicMock:
            if kwargs["params"][_constants.DATE_PARAM] == "2026-09-01":
                return mock_response(404, json_body=self._BODY)
            return mock_response(
                200,
                json_body={
                    "results": [{"id": "L1"}],
                    "hasMoreResults": False,
                },
            )

        mock_get.side_effect = side_effect
        budget = _client.RunBudget(max_calls=1_000)
        tallies: list[_api.MonthTally] = []
        records = list(
            _api.iter_sales_listings(
                site_request(budget, MagicMock()),
                ("MLA1", "MLA2"),
                ("2026-09-01", "2026-08-01"),
                tallies_out=tallies,
            )
        )
        assert len(records) == 2
        by_month = {tally.report_month: tally.kept for tally in tallies}
        assert by_month == {"2026-09-01": 0, "2026-08-01": 2}
        assert budget.error_responses == 0

    @patch("sharkninja.nubimetrics._client.requests.get")
    def test_other_client_errors_still_raise(
        self, mock_get: MagicMock
    ) -> None:
        """The exemption is narrow: a 400 is still a real failure."""
        # The shared helper stubs raise_for_status to be silent, so a real
        # 4xx response has to be simulated here.
        response = mock_response(
            400, json_body={"statusCode": 400, "message": "Bad Request"}
        )
        response.raise_for_status.side_effect = _client.NubimetricsStatusError(
            "400"
        )
        mock_get.return_value = response
        with pytest.raises(_client.NubimetricsStatusError):
            list(
                _api.iter_sales_listings(
                    site_request(
                        _client.RunBudget(max_calls=1_000), MagicMock()
                    ),
                    ("MLA1",),
                    ("2026-08-01",),
                )
            )


class TestAbandonmentCancelsQueuedTasks:
    """Abandoning the stream must stop tasks that have not started.

    The stop flag is only checked inside `put`, so before cancellation every
    queued category still ran its vendor requests before noticing the consumer
    had gone - with retries and timeouts that is minutes of wall clock and a
    slice of the run's call budget spent on records nobody would read.

    A task already in flight still finishes its current page, since `put` is
    where it learns to stop. That residual is bounded by max_workers.
    """

    def test_only_the_running_tasks_execute(self) -> None:
        """One worker, many tasks, consumer stops after the first record."""
        started: list[int] = []
        release = threading.Event()

        def make_task(index: int) -> Any:
            def task(put: Any) -> str:
                started.append(index)
                put({"index": index})
                release.wait(timeout=5)
                return f"done-{index}"

            return task

        tasks = [make_task(i) for i in range(20)]
        stream = _stream_from_pool(tasks, max_workers=1, queue_size=1)
        first = next(stream)

        assert first == {"index": 0}

        real_drain = getattr(_api, "_drain")

        def release_after_cancel(record_queue: Any) -> None:
            real_drain(record_queue)
            release.set()

        with patch.object(_api, "_drain", side_effect=release_after_cancel):
            stream.close()

        # With one worker, task 0 is running and the other 19 were queued.
        # Cancellation must stop them rather than letting each run in turn.
        assert len(started) < 20, "every queued task ran despite abandonment"
        assert 0 in started

    def test_a_consumed_stream_still_runs_every_task(self) -> None:
        """Cancellation must not fire on the normal path."""
        started: list[int] = []

        def make_task(index: int) -> Any:
            def task(put: Any) -> str:
                started.append(index)
                put({"index": index})
                return f"done-{index}"

            return task

        records = list(
            _stream_from_pool(
                [make_task(i) for i in range(10)], max_workers=2, queue_size=4
            )
        )
        assert len(started) == 10
        # The trailing element is the list of task results.
        assert len(records) == 11


class TestAFailureCancelsTheFanOut:
    """One task failing must stop the rest, not let them run to completion.

    Before this, a failure was recorded and as_completed kept waiting for every
    submitted task. Queued categories carried on issuing and retrying vendor
    requests, so a doomed run could spend a large share of the daily allowance
    and stay active for minutes before the consumer ever saw the exception.

    Only the propagation is asserted here. Whether a concurrently running worker
    has observed the stop flag yet is thread interleaving, and every test wired
    to it proved order-dependent - passing alone, failing inside the file. A
    flaky test is worse than none, so the cancellation is documented in
    _stream_from_pool as best-effort rather than pinned by a race.
    """

    def test_the_original_error_still_reaches_the_caller(self) -> None:
        """Cancelling must not replace the exception the caller needs."""

        def failing(_put: Any) -> str:
            raise ValueError("the real cause")

        with pytest.raises(ValueError, match="the real cause"):
            list(_stream_from_pool([failing], max_workers=2, queue_size=4))
