"""
The cache must never outlive a clearance drop.

Clearance is replaced in a drop rather than decaying, so an answer's validity
is decided by where the next drop falls -- not by how old the answer is. A
fixed TTL gets this right or badly wrong depending only on the time of day it
happened to be computed, which is why the expiry is capped by a boundary
rather than being a duration.
"""

import json
import os
import time
from datetime import datetime

import pytest

import result_cache


class TestDropBoundary:
    def test_boundary_is_the_next_one_not_todays_past_one(self):
        now = datetime(2026, 8, 21, 22, 0)
        b = result_cache.next_drop_boundary(now, hour=0, margin_minutes=30)
        assert b == datetime(2026, 8, 22, 0, 30)

    def test_boundary_later_today_is_not_pushed_to_tomorrow(self):
        """00:10 is before the 00:30 margin, so the boundary is 20 minutes away."""
        now = datetime(2026, 8, 21, 0, 10)
        b = result_cache.next_drop_boundary(now, hour=0, margin_minutes=30)
        assert b == datetime(2026, 8, 21, 0, 30)

    def test_margin_holds_the_cache_past_the_hour(self):
        """
        The first scan of the day must not land mid-drop and capture a
        half-updated catalogue.
        """
        now = datetime(2026, 8, 21, 23, 0)
        b = result_cache.next_drop_boundary(now, hour=0, margin_minutes=30)
        assert b.hour == 0 and b.minute == 30


class TestTTL:
    MAX = 8 * 3600

    def test_an_evening_scan_expires_at_the_drop_not_eight_hours_later(self):
        """
        The failure this whole design exists to prevent: a 22:00 scan cached
        for a flat 8 hours serves PRE-drop stock until 06:00 -- through the
        most valuable hours of the day.
        """
        ttl = result_cache.ttl_seconds(datetime(2026, 8, 21, 22, 0), max_ttl_secs=self.MAX)
        assert ttl == pytest.approx(2.5 * 3600, abs=60)
        assert ttl < self.MAX

    def test_a_post_drop_scan_is_capped_by_max_ttl(self):
        """01:00 is 23.5h from the next boundary; the cap keeps it from being served that long."""
        ttl = result_cache.ttl_seconds(datetime(2026, 8, 21, 1, 0), max_ttl_secs=self.MAX)
        assert ttl == self.MAX

    def test_ttl_is_never_negative(self):
        assert result_cache.ttl_seconds(datetime(2026, 8, 21, 0, 29, 59), max_ttl_secs=self.MAX) >= 0

    def test_ttl_shrinks_as_the_boundary_approaches(self):
        early = result_cache.ttl_seconds(datetime(2026, 8, 21, 18, 0), max_ttl_secs=self.MAX)
        late = result_cache.ttl_seconds(datetime(2026, 8, 21, 23, 0), max_ttl_secs=self.MAX)
        assert late < early

    @pytest.mark.parametrize("hour", list(range(0, 24)))
    def test_no_hour_of_the_day_can_be_served_across_a_drop(self, hour):
        """The property that matters, asserted for every start time."""
        now = datetime(2026, 8, 21, hour, 15)
        ttl = result_cache.ttl_seconds(now, max_ttl_secs=self.MAX)
        boundary = result_cache.next_drop_boundary(now)
        assert (now.timestamp() + ttl) <= boundary.timestamp() + 1


class TestPersistence:
    @pytest.fixture
    def payload(self, tmp_path):
        p = tmp_path / "all_products_user_0920.json"
        p.write_text(json.dumps({"products": [{"itemId": "1"}]}))
        return str(p)

    def test_a_stored_result_is_served_back(self, tmp_path, payload):
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        assert c.put("0920", payload) is True
        hit = c.get("0920")
        assert hit and json.load(open(hit))["products"][0]["itemId"] == "1"

    def test_it_survives_a_restart(self, tmp_path, payload):
        """
        An in-memory cache with an 8 hour TTL silently becomes a 0 second cache
        on every deploy, and every user arriving afterwards pays for a cold
        scan at once -- the exact load spike caching is meant to remove.
        """
        d = str(tmp_path / "cache")
        result_cache.DealsCache(d).put("0920", payload)
        assert result_cache.DealsCache(d).get("0920") is not None

    def test_an_expired_entry_is_not_served(self, tmp_path, payload, monkeypatch):
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        c.put("0920", payload)
        real = time.time
        monkeypatch.setattr(time, "time", lambda: real() + 9 * 3600)
        assert c.get("0920") is None

    def test_unreadable_metadata_is_not_served(self, tmp_path, payload):
        """An entry we cannot prove is fresh must not be served."""
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        c.put("0920", payload)
        with open(c._meta_path("0920"), "w") as fh:
            fh.write("{ truncated")
        assert c.get("0920") is None

    def test_a_missing_payload_is_not_served(self, tmp_path, payload):
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        c.put("0920", payload)
        os.remove(c._payload_path("0920"))
        assert c.get("0920") is None

    def test_stores_do_not_share_entries(self, tmp_path, payload):
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        c.put("0920", payload)
        assert c.get("2667") is None

    def test_disabled_cache_stores_and_serves_nothing(self, tmp_path, payload):
        c = result_cache.DealsCache(str(tmp_path / "cache"), enabled=False)
        assert c.put("0920", payload) is False
        assert c.get("0920") is None

    def test_purge_removes_only_expired_entries(self, tmp_path, payload, monkeypatch):
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        c.put("0920", payload)
        assert c.purge_expired() == 0
        real = time.time
        monkeypatch.setattr(time, "time", lambda: real() + 9 * 3600)
        assert c.purge_expired() == 1
        assert c.get("0920") is None

    def test_put_is_atomic_enough_to_never_leave_a_bare_payload(self, tmp_path, payload):
        """A reader that finds metadata must find the payload already there."""
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        c.put("0920", payload)
        assert os.path.exists(c._payload_path("0920"))
        assert not os.path.exists(c._payload_path("0920") + ".tmp")
        assert not os.path.exists(c._meta_path("0920") + ".tmp")


class TestEmptinessIsNeverCached:
    """
    Caching an empty result turns one refused request into hours of
    confidently-served emptiness. Measured live: enrichment answered a
    wholesale block with 482 Access Denied responses, wrote a 2-byte "[]",
    and exited 0 -- from a scan that had just found 985 clearance signals.
    """

    def test_an_empty_list_is_not_cached(self, tmp_path):
        src = tmp_path / "all_products_u_0920.json"
        src.write_text("[]")
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        assert c.put("0920", str(src)) is False
        assert c.get("0920") is None

    def test_an_empty_object_is_not_cached(self, tmp_path):
        src = tmp_path / "p.json"
        src.write_text("{}")
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        assert c.put("0920", str(src)) is False

    def test_unparseable_output_is_not_cached(self, tmp_path):
        """A truncated write is a failure, not a result."""
        src = tmp_path / "p.json"
        src.write_text('[{"itemId": "1"')
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        assert c.put("0920", str(src)) is False

    def test_a_real_result_is_still_cached(self, tmp_path):
        src = tmp_path / "p.json"
        src.write_text(json.dumps([{"itemId": "1"}]))
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        assert c.put("0920", str(src)) is True

    def test_a_previous_good_entry_survives_a_failed_run(self, tmp_path):
        """
        A refused run must not evict the last good answer -- that would make a
        blocked gateway strictly worse than no cache at all.
        """
        good = tmp_path / "good.json"
        good.write_text(json.dumps([{"itemId": "1"}]))
        empty = tmp_path / "empty.json"
        empty.write_text("[]")
        c = result_cache.DealsCache(str(tmp_path / "cache"))
        c.put("0920", str(good))
        c.put("0920", str(empty))
        hit = c.get("0920")
        assert hit and json.load(open(hit)) == [{"itemId": "1"}]
