"""
A refused enrichment is not a store with nothing in it.

products.py used to answer a wholesale block by writing an empty list "to
maintain contract" and exiting 0. Measured against the live gateway: 482
Access Denied responses, exit code 0, a 2-byte "[]" -- produced from a scan
that had just found 985 clearance signals at that store. Downstream, the bot
saw returncode 0, published a link to an empty page, and charged the user a
weekly quota slot for it.

This is the same failure the scanner had, in the third phase: a run that got
no answer being reported as an answer of "nothing".
"""

import inspect



class TestProductsSignalsBlocked:
    def test_the_blocked_exit_code_matches_the_scanners(self):
        import products
        import stockcheck

        assert products.EXIT_ALL_BLOCKED == stockcheck.EXIT_ALL_BLOCKED

    def test_a_blocked_run_is_its_own_exception_type(self):
        import products

        assert issubclass(products.EnrichmentBlockedError, RuntimeError)

    def test_the_empty_list_contract_is_gone(self):
        """Writing '[]' on a failed run is what made a block indistinguishable."""
        import products

        src = inspect.getsource(products.run_store)
        assert "maintain contract" not in src
        assert "EnrichmentBlockedError" in src

    def test_a_coverage_floor_decides_it(self):
        import products

        assert 0.0 < products.ENRICH_MIN_COVERAGE <= 1.0

    def test_resolving_nothing_is_below_the_floor(self):
        import products

        assert (0 / 758) < products.ENRICH_MIN_COVERAGE

    def test_resolving_nearly_everything_is_above_the_floor(self):
        """Individual items legitimately drop out; that must not fail a run."""
        import products

        assert (740 / 758) >= products.ENRICH_MIN_COVERAGE

    def test_the_exception_maps_to_the_blocked_exit_code(self):
        import products

        src = inspect.getsource(products.main)
        assert "EnrichmentBlockedError" in src
        assert "EXIT_ALL_BLOCKED" in src


class TestTheBotHonoursIt:
    def test_a_blocked_enrichment_is_handled_before_the_generic_failure(self):
        import bot

        src = inspect.getsource(bot.process_get_deals)
        blocked = src.index("enrichment blocked for store")
        generic = src.index("products.py failed with returncode")
        assert blocked < generic, "the generic handler would swallow it"

    def test_a_blocked_enrichment_does_not_charge_a_weekly_scan(self):
        import bot

        src = inspect.getsource(bot.process_get_deals)
        start = src.index("enrichment blocked for store")
        tail = src[start:src.index("products.py failed with returncode")]
        assert "_record_usage_once()" not in tail

    def test_a_blocked_enrichment_is_never_cached(self):
        """
        The cache would otherwise serve the emptiness for hours, turning one
        refused request into a whole day of wrong answers.
        """
        import bot

        src = inspect.getsource(bot.process_get_deals)
        start = src.index("enrichment blocked for store")
        tail = src[start:src.index("products.py failed with returncode")]
        assert "_deals_cache.put" not in tail


class TestEnrichmentFallsBackToBrowser:
    """
    The API transport is refused under sustained use regardless of address.
    Measured from a clean IP against a real store's 758 clearance signals:

        API,     400 workers -> 482 Access Denied, 0 items resolved
        API,      50 workers ->  84 Access Denied, 49 of 100 resolved
        API,      20 workers -> 1,390 Access Denied over the full run, 0 resolved
        browser,  2 sessions ->   0 Access Denied, 70 of 100 resolved in 31s

    Lower concurrency delays the block rather than avoiding it, so the fix is
    the transport, not the tuning -- the same conclusion the scan reached. The
    scan already falls back automatically; without the same fallback here the
    scan finds the clearance and the user is then told there is none.
    """

    def test_the_fallback_exists_and_precedes_the_failure_path(self):
        import bot

        src = inspect.getsource(bot.process_get_deals)
        fallback = src.index("retrying in browser mode")
        blocked = src.index("enrichment blocked for store")
        assert fallback < blocked

    def test_the_fallback_actually_asks_for_a_browser(self):
        import bot

        src = inspect.getsource(bot.process_get_deals)
        start = src.index("retrying in browser mode")
        tail = src[start:src.index("enrichment blocked for store")]
        assert '"--browser"' in tail
        assert "--multi-browser" in tail

    def test_it_does_not_retry_when_already_in_browser_mode(self):
        """Re-running the identical command would just fail identically."""
        import bot

        src = inspect.getsource(bot.process_get_deals)
        assert "if p_rc == STOCKCHECK_EXIT_ALL_BLOCKED and not _enrich_browser_first:" in src

    def test_the_fallback_result_replaces_the_return_code(self):
        """A successful retry must not still be treated as the failure."""
        import bot

        src = inspect.getsource(bot.process_get_deals)
        start = src.index("retrying in browser mode")
        tail = src[start:src.index("enrichment blocked for store")]
        assert "p_rc = int(p_rc_raw)" in tail

    def test_capacity_starvation_does_not_crash_the_fallback(self):
        import bot

        src = inspect.getsource(bot.process_get_deals)
        start = src.index("retrying in browser mode")
        tail = src[start:src.index("enrichment blocked for store")]
        assert "except TimeoutError" in tail
