"""
A blocked scan must never look like an empty store.

This is the same failure the API path had, in the browser path: the worker
`continue`d past any rejected page with a debug-level log line, so a session
that was 403ed on every request finished "successfully" with zero products --
indistinguishable from a store that genuinely has no clearance. /getdeals
reports that to the user as "No Clearance Items Found" and charges a weekly
quota slot for it.

It also poisons any analysis built on scan output: a survey that treats
"never asked" as "no clearance here" produces a nav-param list that
confidently excludes categories it never actually tested. That happened --
a store reported 35 productive categories on a blocked run and 300/300 with
1,398 products once the session was clean.
"""

import pytest

import stockcheck


class TestBlockTracker:
    def test_a_clean_run_never_aborts(self):
        tracker = stockcheck.BrowserBlockTracker()
        for _ in range(200):
            tracker.record(True, 200)
        assert tracker.should_abort() is False
        assert tracker.block_ratio == 0.0

    def test_wholesale_rejection_aborts(self):
        tracker = stockcheck.BrowserBlockTracker()
        for _ in range(stockcheck.BLOCK_ABORT_MIN_SAMPLE + 5):
            tracker.record(False, 403)
        assert tracker.should_abort() is True

    def test_a_small_sample_is_not_enough_to_conclude(self):
        """Early noise must not abort a run that would have recovered."""
        tracker = stockcheck.BrowserBlockTracker()
        for _ in range(stockcheck.BLOCK_ABORT_MIN_SAMPLE - 1):
            tracker.record(False, 403)
        assert tracker.should_abort() is False

    def test_a_minority_of_rejections_is_tolerated(self):
        """Individual 403s happen; only wholesale rejection is a block."""
        tracker = stockcheck.BrowserBlockTracker()
        for _ in range(150):
            tracker.record(True, 200)
        for _ in range(30):
            tracker.record(False, 403)
        assert tracker.should_abort() is False

    @pytest.mark.parametrize("status", [206, 401, 403, 407, 429])
    def test_every_rejection_status_counts_as_blocked(self, status):
        tracker = stockcheck.BrowserBlockTracker()
        tracker.record(False, status)
        assert tracker.blocked == 1
        assert tracker.other_failed == 0

    @pytest.mark.parametrize("status", [404, 500, 502])
    def test_other_failures_are_not_blocks(self, status):
        """A 500 is the gateway breaking, not the gateway refusing us."""
        tracker = stockcheck.BrowserBlockTracker()
        tracker.record(False, status)
        assert tracker.blocked == 0
        assert tracker.other_failed == 1

    def test_unparseable_status_is_not_counted_as_a_block(self):
        tracker = stockcheck.BrowserBlockTracker()
        tracker.record(False, None)
        tracker.record(False, "weird")
        assert tracker.blocked == 0
        assert tracker.other_failed == 2

    def test_the_warning_is_emitted_once(self):
        tracker = stockcheck.BrowserBlockTracker()
        tracker.warn_once()
        assert tracker._warned is True
        tracker.warn_once()  # must not raise or re-log


class TestBlockedIsItsOwnOutcome:
    def test_blocked_exit_code_is_distinct(self):
        assert stockcheck.EXIT_ALL_BLOCKED == 3
        assert stockcheck.EXIT_ALL_BLOCKED not in (0, 1, 2)

    def test_the_bot_keys_off_the_same_code(self):
        import bot

        assert bot.STOCKCHECK_EXIT_ALL_BLOCKED == stockcheck.EXIT_ALL_BLOCKED

    def test_blocked_error_is_not_a_generic_failure(self):
        """
        It must be catchable separately from a crash, so the caller can retry in
        a different mode instead of reporting an empty store.
        """
        assert issubclass(stockcheck.BrowserBlockedError, RuntimeError)


class TestCoverageIsEnforced:
    """
    A worker that bails out on a blocked patch leaves its remaining categories
    unscanned. The products it did collect are real, but the run is not evidence
    about the categories it never reached.
    """

    def test_a_coverage_floor_exists_and_is_strict(self):
        assert 0.5 < stockcheck.BLOCK_MIN_COVERAGE <= 1.0

    def test_partial_coverage_would_be_rejected(self):
        """The exact shape observed: 213 of 300 categories reached."""
        coverage = 213 / 300
        assert coverage < stockcheck.BLOCK_MIN_COVERAGE

    def test_full_coverage_is_accepted(self):
        assert 300 / 300 >= stockcheck.BLOCK_MIN_COVERAGE


class TestVerdict:
    """
    `_raise_if_blocked` is the single place all three browser paths ask "was
    that an answer or a rejection?", so its edges are what actually decide
    whether a blocked run reaches the user as an empty store.
    """

    @pytest.fixture(autouse=True)
    def _restore_global(self):
        before = stockcheck.SCAN_ALL_FIRST_PAGES_FAILED
        yield
        stockcheck.SCAN_ALL_FIRST_PAGES_FAILED = before

    @staticmethod
    def _tracker(ok=0, blocked=0, other=0):
        t = stockcheck.BrowserBlockTracker()
        for _ in range(ok):
            t.record(True, 200)
        for _ in range(blocked):
            t.record(False, 403)
        for _ in range(other):
            t.record(False, 500)
        return t

    def test_a_clean_full_run_passes(self):
        navs = [f"N-{i}" for i in range(300)]
        stockcheck._raise_if_blocked(self._tracker(ok=300), navs, "test")

    def test_wholesale_rejection_raises(self):
        navs = [f"N-{i}" for i in range(300)]
        with pytest.raises(stockcheck.BrowserBlockedError):
            stockcheck._raise_if_blocked(self._tracker(blocked=300), navs, "test")
        assert stockcheck.SCAN_ALL_FIRST_PAGES_FAILED is True

    def test_partial_coverage_raises_even_though_nothing_was_rejected_at_the_end(self):
        """
        The exact run that exposed this: a worker aborted on a blocked patch,
        the others finished clean, and the scan exited 0 with 87 categories
        never asked about -- which a survey would record as "empty everywhere".
        """
        navs = [f"N-{i}" for i in range(300)]
        with pytest.raises(stockcheck.BrowserBlockedError):
            stockcheck._raise_if_blocked(self._tracker(ok=150, blocked=63), navs, "test")

    def test_a_run_that_never_started_is_not_diagnosed_as_blocked(self):
        """
        Zero attempts is a browser that failed to start, which the callers
        already recover from by falling back. Calling that "blocked" would
        remove the fallback.
        """
        navs = [f"N-{i}" for i in range(300)]
        stockcheck._raise_if_blocked(self._tracker(), navs, "test")
        assert stockcheck.SCAN_ALL_FIRST_PAGES_FAILED is False

    def test_a_half_rejected_run_is_not_a_scan(self):
        """
        Measured: 423 answered, 377 rejected, out of 800 requested. Every one of
        those 800 was *attempted*, so counting attempts called this "coverage
        800/800 (100%%)" and let it exit 0 -- handing back a store missing 47%%
        of its catalogue as though it were complete. Coverage has to mean
        answered.
        """
        navs = [f"N-{i}" for i in range(800)]
        with pytest.raises(stockcheck.BrowserBlockedError):
            stockcheck._raise_if_blocked(self._tracker(ok=423, blocked=377), navs, "test")

    def test_a_few_rejections_do_not_sink_an_otherwise_complete_scan(self):
        """The floor has to tolerate noise, or nothing would ever return."""
        navs = [f"N-{i}" for i in range(800)]
        stockcheck._raise_if_blocked(self._tracker(ok=790, blocked=10), navs, "test")

    def test_server_errors_alone_are_not_a_block(self):
        navs = [f"N-{i}" for i in range(100)]
        stockcheck._raise_if_blocked(self._tracker(ok=95, other=5), navs, "test")

    def test_coverage_is_answers_over_requests(self):
        """
        Pinned as arithmetic because the difference between the two definitions
        is invisible in a passing log line and worth 47%% of a catalogue.
        """
        navs = [f"N-{i}" for i in range(1000)]
        # 900 answered, 100 refused: every category was attempted, 90% answered.
        with pytest.raises(stockcheck.BrowserBlockedError):
            stockcheck._raise_if_blocked(self._tracker(ok=900, blocked=100), navs, "test")

    def test_every_first_page_rejected_raises_below_the_sample_floor(self):
        """A short list can still be wholly rejected; 5/5 is unambiguous."""
        navs = [f"N-{i}" for i in range(5)]
        with pytest.raises(stockcheck.BrowserBlockedError):
            stockcheck._raise_if_blocked(self._tracker(blocked=5), navs, "test")


class TestEveryBrowserPathIsWired:
    """
    Three browser implementations reach the gateway (nodriver, uc/selenium,
    playwright) and all three had the same silent `continue`. Fixing only the
    default one leaves the fallbacks free to report a blocked store as empty --
    and the fallbacks are exactly what runs when things are already going wrong.
    """

    @pytest.mark.parametrize(
        "worker",
        ["_nodriver_worker_scan", "_browser_worker_scan", "_playwright_worker_scan"],
    )
    def test_worker_accepts_the_shared_tracker(self, worker):
        import inspect

        params = inspect.signature(getattr(stockcheck, worker)).parameters
        assert "block_tracker" in params

    @pytest.mark.parametrize(
        "caller",
        ["_scan_all_browser_nodriver", "_scan_all_browser_playwright", "scan_all_browser"],
    )
    def test_caller_builds_a_tracker_and_asks_for_a_verdict(self, caller):
        import inspect

        src = inspect.getsource(getattr(stockcheck, caller))
        assert "BrowserBlockTracker()" in src, f"{caller} never counts rejections"
        assert "_raise_if_blocked(" in src, f"{caller} never checks the verdict"

    def test_one_tracker_per_run_not_one_per_worker(self):
        """
        The gateway rejects the session. A per-worker tracker would split the
        evidence N ways and none of them would cross the threshold.
        """
        import inspect

        for caller in ("_scan_all_browser_nodriver", "_scan_all_browser_playwright"):
            src = inspect.getsource(getattr(stockcheck, caller))
            assert src.count("BrowserBlockTracker()") == 1


class TestTheUserIsToldTheDifference:
    def test_getdeals_reports_blocked_separately_from_a_crash(self):
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        blocked_branch = src.index("if rc == STOCKCHECK_EXIT_ALL_BLOCKED:")
        generic_branch = src.index("if rc != 0:")
        assert blocked_branch < generic_branch, "the generic handler would swallow it"

    def test_a_blocked_scan_does_not_burn_a_weekly_slot(self):
        """
        The scan got no answer, so charging for it is charging for nothing --
        the whole reason blocked has its own exit code.
        """
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        blocked = src.index("if rc == STOCKCHECK_EXIT_ALL_BLOCKED:")
        tail = src[blocked : src.index("if rc != 0:")]
        assert "_record_usage_once()" not in tail
        assert "return" in tail


class TestDeepPagesAreAccountedFor:
    """
    Clearance lives on deep pages, not page 1. Measured against the live
    gateway across 12 multi-page categories at one store, page 1 held clearance
    in ZERO of them -- Home Depot sorts clearance to the back of a category.

    So a pagination request that fails is not a rounding error. Before this,
    such a page hit `continue` with a debug-level log and the scan still
    reported success, having quietly returned fewer deals than the store had.
    """

    @staticmethod
    def _tracker(requested, answered):
        t = stockcheck.DeepPageTracker()
        t.add_requested(requested)
        t.add_answered(answered)
        return t

    def test_coverage_of_a_complete_pass(self):
        t = self._tracker(500, 500)
        assert t.coverage == 1.0
        assert t.missing == 0

    def test_coverage_counts_what_came_back(self):
        t = self._tracker(500, 400)
        assert t.coverage == pytest.approx(0.8)
        assert t.missing == 100

    def test_a_run_with_no_pagination_needed_is_complete(self):
        """Every category fitting on one page is a real, complete answer."""
        stockcheck._raise_if_pages_lost(self._tracker(0, 0), "test")

    def test_a_complete_pagination_pass_is_accepted(self):
        stockcheck._raise_if_pages_lost(self._tracker(1200, 1200), "test")

    def test_losing_most_of_the_pagination_raises(self):
        with pytest.raises(stockcheck.BrowserBlockedError):
            stockcheck._raise_if_pages_lost(self._tracker(1200, 600), "test")

    def test_a_handful_of_lost_pages_is_tolerated(self):
        """The floor has to absorb noise, or no scan would ever return."""
        stockcheck._raise_if_pages_lost(self._tracker(1000, 985), "test")

    def test_the_floor_is_strict_enough_to_matter(self):
        assert 0.5 < stockcheck.DEEP_PAGE_MIN_COVERAGE <= 1.0

    def test_lost_pages_are_retried_before_being_declared_lost(self):
        """A transient drop must cost a retry, not the deals on that page."""
        assert stockcheck.DEEP_PAGE_ATTEMPTS >= 2

    def test_the_worker_accepts_a_deep_tracker(self):
        import inspect

        assert "deep_tracker" in inspect.signature(stockcheck._nodriver_worker_scan).parameters

    def test_the_caller_builds_one_and_checks_the_verdict(self):
        import inspect

        src = inspect.getsource(stockcheck._scan_all_browser_nodriver)
        assert "DeepPageTracker()" in src
        assert "_raise_if_pages_lost(" in src

    def test_unanswered_pages_are_carried_between_attempts(self):
        """
        The bug this replaced: a failed batch was skipped and the loop moved
        on, so nothing downstream could tell those pages had gone missing.
        """
        import inspect

        src = inspect.getsource(stockcheck._nodriver_worker_scan)
        assert "failed.append(item)" in src, "batch losses are not collected"
        assert "pending = failed" in src, "losses are not retried"

    def test_first_page_and_deep_page_verdicts_are_separate(self):
        """
        They describe different damage and must not be collapsed: one means a
        category was never discovered, the other that it was discovered and
        then partly discarded.
        """
        assert stockcheck._raise_if_blocked is not stockcheck._raise_if_pages_lost
