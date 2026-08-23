"""
Tests for how the scan pool survives a low-quality proxy list.

Measured against the live gateway with a 10-proxy commodity datacenter pool:
one proxy answered 200 on 6/6 attempts, the other nine answered 206
GenericError or 403 on 6/6 -- while the identical headers went direct at 6/6.
The block is on the IP, not on the declared browser identity (which is the
*other* 206 cause, documented in ARCHITECTURE.md).

A pool that bad is the normal operating condition, so the failure modes it
provokes have to be survivable rather than fatal:

* quarantining every route must not abort a scan that is minutes in
* a route blocked at 09:00 is often fine at 09:10, so quarantine expires
* DIRECT is the last resort and must never be retired
"""

import time

import pytest

import stockcheck as sc

PROXIES = ["http://p1:1111", "http://p2:2222", "http://p3:3333"]


@pytest.fixture
def revive_fast(monkeypatch):
    monkeypatch.setattr(sc, "PROXY_REVIVE_SECS", 1)
    return 1


class TestQuarantineIsNotDeath:
    def test_disabling_every_route_does_not_raise(self):
        """
        The regression: pool.next() used to raise RuntimeError once the last
        route was disabled, killing a scan that had merely hit a rough patch.
        With nine of ten proxies hard-blocked, that is reached routinely.
        """
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=False)
        for idx in range(len(PROXIES)):
            pool.disable(idx, "206_GenericError_x6")

        idx, proxy = pool.next()
        assert proxy in PROXIES

    def test_early_revival_puts_the_route_on_probation(self):
        """A force-revived route still carries a cooldown; it is not trusted."""
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=False)
        for idx in range(len(PROXIES)):
            pool.disable(idx, "blocked")
        idx, _ = pool.next()
        assert pool.cooldown_until.get(idx, 0) > time.time()

    def test_healthy_count_reflects_quarantine(self):
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=False)
        assert pool.healthy_route_count() == 3
        pool.disable(0, "blocked")
        assert pool.healthy_route_count() == 2


class TestRevival:
    def test_route_returns_after_its_window(self, revive_fast):
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=False)
        pool.disable(0, "206")
        assert pool.healthy_route_count() == 2

        time.sleep(revive_fast + 0.2)
        pool._revive_due(time.time())
        assert pool.healthy_route_count() == 3

    def test_revival_clears_the_counters_that_condemned_it(self, revive_fast):
        """
        Coming back with the 206 counter still at the threshold would re-disable
        the route on its first request, so revival would achieve nothing.
        """
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=False)
        for _ in range(sc.GENERICERROR_206_DISABLE_THRESHOLD):
            pool.record_generic206(0)
        pool.disable(0, "206")

        time.sleep(revive_fast + 0.2)
        pool._revive_due(time.time())
        assert pool.generic206_counts.get(0, 0) == 0
        assert pool.fail_counts.get(0, 0) == 0

    def test_repeat_offenders_back_off(self):
        """A permanently dead proxy should be probed less and less often."""
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=False)
        waits = []
        for _ in range(3):
            pool.disable(0, "206")
            waits.append(pool.revive_at[0] - time.time())
            pool.disabled.pop(0)
            pool.revive_at.pop(0)
        assert waits[0] < waits[1] < waits[2]

    def test_backoff_is_capped(self):
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=False)
        for _ in range(12):
            pool.disable(0, "206")
            pool.disabled.pop(0)
            pool.revive_at.pop(0)
        pool.disable(0, "206")
        ceiling = sc.PROXY_REVIVE_SECS * sc.PROXY_REVIVE_BACKOFF_MAX
        assert pool.revive_at[0] - time.time() <= ceiling + 1

    def test_revival_can_be_switched_off(self, monkeypatch):
        """PROXY_REVIVE_SECS=0 keeps the old permanent-retirement behaviour."""
        monkeypatch.setattr(sc, "PROXY_REVIVE_SECS", 0)
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=False)
        pool.disable(0, "206")
        assert 0 not in pool.revive_at
        pool._revive_due(time.time() + 100_000)
        assert 0 in pool.disabled


class TestDirectIsNeverRetired:
    def test_direct_route_is_not_quarantined(self):
        """
        DIRECT is the only route measured to work reliably with a commodity
        pool. Retiring it converts a degraded scan into one that returns
        nothing at all.
        """
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=True)
        assert pool.direct_idx is not None
        pool.disable(pool.direct_idx, "206_GenericError_x6")
        assert pool.direct_idx not in pool.disabled

    def test_direct_still_takes_a_cooldown(self):
        """Not retiring it is not the same as ignoring its failures."""
        pool = sc.ProxyPool(PROXIES, allow_direct_fallback=True)
        pool.disable(pool.direct_idx, "206")
        assert pool.cooldown_until.get(pool.direct_idx, 0) > time.time()

    def test_direct_exists_when_the_pool_is_empty(self):
        """An empty proxy file must degrade to direct, not to no routes."""
        pool = sc.ProxyPool([], allow_direct_fallback=False)
        assert pool.direct_idx is not None
        idx, proxy = pool.next()
        assert proxy is None


class TestProxyOnlyDegradation:
    def test_defaults_allow_degrading_to_direct(self):
        """
        /getdeals passes --proxy-only. With a pool where 9 of 10 routes are
        blocked, aborting on "no healthy proxies" means the command reports
        'No Clearance Items Found' and charges the user a weekly quota slot.
        """
        assert sc.PROXY_ONLY_STRICT is False
        assert sc.PROXY_ONLY_MIN_HEALTHY >= 1
