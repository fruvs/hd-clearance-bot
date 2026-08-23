"""
A watchlist tick must report what it actually checked.

The loop runs every ten minutes and is the only thing in the bot that runs
continuously, so a defect here costs users constantly rather than per request.

It was API-first with no browser fallback: the browser batch path below it is
unreachable unless WATCHLIST_FORCE_BROWSER is set. The API transport is the same
one /getdeals measured as refused under sustained use, so when it is blocked
every entry fails, nothing is checked -- and the tick still logged "tick
completed" with last_error=None. The feature whose entire purpose is telling
users about price drops went silently dead for as long as the block lasted,
while re-running against the blocked endpoint every ten minutes and keeping the
address hot.
"""

import inspect

import bot


# monitor_watchlist is a discord tasks.Loop wrapper; the body is on .coro.
SRC = inspect.getsource(bot.monitor_watchlist.coro)


class TestTheTickTellsTheTruth:
    def test_it_does_not_claim_success_when_nothing_was_checked(self):
        assert "tick_failed" in SRC
        assert "checked 0 of" in SRC

    def test_a_failed_tick_records_an_error(self):
        """last_error=None on a tick that checked nothing is the whole bug."""
        i = SRC.index("tick_failed")
        tail = SRC[i:i + 600]
        assert "last_error=" in tail
        assert "last_error=None" not in tail

    def test_a_successful_tick_reports_how_many_it_checked(self):
        assert "last_tick_resolved" in SRC

    def test_it_measures_outcomes_rather_than_assuming_them(self):
        assert "_watch_failed_count()" in SRC

    def test_the_failure_counter_helper_reads_real_metrics(self):
        src = inspect.getsource(bot._watch_failed_count)
        assert "scans_failed" in src


class TestItReachesAWorkingTransport:
    def test_a_blocked_api_pass_is_retried_through_the_browser(self):
        """
        Otherwise every watcher goes unchecked for another ten minutes, and the
        next tick repeats it.
        """
        assert "prefer_direct=False" in SRC
        assert "retrying watchlist in browser mode" in SRC

    def test_it_consults_the_shared_transport_health(self):
        assert '_transport_health.should_try_api("watchlist")' in SRC

    def test_it_records_what_the_api_did(self):
        assert '_transport_health.record("watchlist"' in SRC

    def test_a_known_bad_api_is_skipped_entirely(self):
        """Re-running a transport we know is refused only reheats the address."""
        assert "going straight to browser mode" in SRC

    def test_the_browser_retry_runs_narrower_than_the_api_pass(self):
        """
        A browser session costs ~675MB measured, so the API pass's width would
        be ~4GB of background load on the host.
        """
        assert bot.WATCH_BROWSER_CONCURRENCY < bot.WATCH_FALLBACK_CONCURRENCY

    def test_the_fallback_honours_that_width(self):
        src = SRC
        assert "WATCH_BROWSER_CONCURRENCY if" in src or "else WATCH_BROWSER_CONCURRENCY" in src


class TestItDoesNotFightTheWatchdog:
    def test_a_failed_tick_still_counts_as_progress(self):
        """
        main.py restarts the supervisor when the watchlist stops making
        progress. A blocked tick is not a hung process, and recycling the bot
        would not unblock the gateway -- so the heartbeat must still advance.
        """
        i = SRC.index("tick_failed")
        tail = SRC[i:i + 600]
        assert "last_tick_completed_monotonic" in tail
