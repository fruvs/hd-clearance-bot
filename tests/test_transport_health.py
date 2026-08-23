"""
Prefer whichever transport is actually working.

Both /getdeals phases are API-first with a browser fallback. That order was
right when the API worked; measured against the live gateway from a clean
address it currently does not:

    enrichment, API      -> answers ~167 items, then refuses the rest
    enrichment, browser  -> 0 refusals, 70 of 100 resolved in 31s
    scan, API            -> refused outright

Hard-coding browser-first would be wrong in the other direction: the API is
much cheaper when it works (no browser process, no ~4.4MB session warmup, far
less RAM per concurrent user) and its blocks have been seen to lift. So the
order is decided by what happened last time, with a periodic re-probe.
"""

import time

import transport_health


def _health(tmp_path, **kw):
    return transport_health.TransportHealth(str(tmp_path / "th.json"), **kw)


class TestBreaker:
    def test_a_fresh_install_tries_the_cheap_transport(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            h = transport_health.TransportHealth(f"{d}/th.json")
            assert h.should_try_api("scan") is True

    def test_one_bad_run_does_not_move_everyone_onto_browsers(self, tmp_path):
        """A single unlucky run is not evidence about the gateway."""
        h = _health(tmp_path)
        h.record("scan", blocked=True)
        assert h.should_try_api("scan") is True

    def test_repeated_blocks_open_the_breaker(self, tmp_path):
        h = _health(tmp_path)
        for _ in range(transport_health.OPEN_AFTER_FAILURES):
            h.record("scan", blocked=True)
        assert h.should_try_api("scan") is False
        assert h.status("scan") == "unhealthy"

    def test_a_success_closes_it_immediately(self, tmp_path):
        """
        The failure mode is wholesale refusal, not flakiness -- so one clean run
        means the gateway is answering and the cheap path is available again.
        """
        h = _health(tmp_path)
        for _ in range(transport_health.OPEN_AFTER_FAILURES):
            h.record("scan", blocked=True)
        h.record("scan", blocked=False)
        assert h.should_try_api("scan") is True
        assert h.status("scan") == "healthy"

    def test_it_re_probes_after_the_cooldown(self, tmp_path, monkeypatch):
        """
        Without this the bot would sit on the expensive transport forever, long
        after the block lifted.
        """
        h = _health(tmp_path)
        for _ in range(transport_health.OPEN_AFTER_FAILURES):
            h.record("scan", blocked=True)
        assert h.should_try_api("scan") is False
        real = time.time
        monkeypatch.setattr(time, "time", lambda: real() + transport_health.COOLDOWN_SECS + 1)
        assert h.should_try_api("scan") is True
        assert h.status("scan") == "probing"

    def test_the_phases_are_judged_separately(self, tmp_path):
        """The scan and the enrichment hit different endpoints."""
        h = _health(tmp_path)
        for _ in range(transport_health.OPEN_AFTER_FAILURES):
            h.record("enrich", blocked=True)
        assert h.should_try_api("enrich") is False
        assert h.should_try_api("scan") is True

    def test_it_survives_a_restart(self, tmp_path):
        """
        The knowledge is about the gateway, not this process: a restart must not
        send the next user back through an attempt we know fails.
        """
        h = _health(tmp_path)
        for _ in range(transport_health.OPEN_AFTER_FAILURES):
            h.record("enrich", blocked=True)
        assert _health(tmp_path).should_try_api("enrich") is False

    def test_corrupt_state_fails_open(self, tmp_path):
        """Losing the record must not strand the bot on the expensive path."""
        (tmp_path / "th.json").write_text("{ truncated")
        assert _health(tmp_path).should_try_api("scan") is True

    def test_it_can_be_switched_off(self, tmp_path):
        h = _health(tmp_path, enabled=False)
        for _ in range(10):
            h.record("scan", blocked=True)
        assert h.should_try_api("scan") is True


class TestWiring:
    def test_both_phases_consult_it(self):
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        assert '_transport_health.should_try_api("scan")' in src
        assert '_transport_health.should_try_api("enrich")' in src

    def test_both_phases_report_their_outcome(self):
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        assert '_transport_health.record("scan"' in src
        assert '_transport_health.record("enrich"' in src

    def test_a_browser_first_run_records_no_api_verdict(self):
        """
        A run that never attempted the API learned nothing about it; recording a
        verdict anyway would keep the breaker latched open forever.
        """
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        assert "if not _scan_browser_first:" in src
        assert "if not _enrich_browser_first:" in src

    def test_an_unhealthy_api_starts_in_browser_mode(self):
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        assert "_scan_browser_first = force_getdeals_browser or not _api_scan_ok" in src
        assert "_enrich_browser_first = force_getdeals_browser or not _api_enrich_ok" in src
