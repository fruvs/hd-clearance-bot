"""
Item lookups are cached by state, so the same question is not paid for twice.

State and nationwide scans are the expensive shapes -- a scan-all touches every
store in the file. Single-store lookups are deliberately never cached: they are
the cheapest scan and the one people run standing in the aisle, wanting the
number as it is right now.

Keying per state rather than per request shape is what lets a scan-all skip a
state someone already scanned this morning and fold those rows in instead.
"""

import time

import itemscan_cache


STORES = {
    "TX": [{"storeId": "1", "zipCode": "75001"}, {"storeId": "2", "zipCode": "75002"}],
    "CA": [{"storeId": "3", "zipCode": "90001"}],
    "NY": [{"storeId": "4", "zipCode": "10001"}],
}


def cache(tmp_path, **kw):
    return itemscan_cache.ItemScanCache(str(tmp_path / "c"), **kw)


class TestPerStateStorage:
    def test_a_stored_state_reads_back(self, tmp_path):
        c = cache(tmp_path)
        assert c.put_state("999", "TX", [{"storeId": "1"}]) is True
        assert c.get_state("999", "TX") == [{"storeId": "1"}]

    def test_states_do_not_bleed_into_each_other(self, tmp_path):
        c = cache(tmp_path)
        c.put_state("999", "TX", [{"storeId": "1"}])
        assert c.get_state("999", "CA") is None

    def test_items_do_not_bleed_into_each_other(self, tmp_path):
        c = cache(tmp_path)
        c.put_state("999", "TX", [{"storeId": "1"}])
        assert c.get_state("111", "TX") is None

    def test_an_empty_state_is_a_real_answer_and_is_kept(self, tmp_path):
        """
        'Not on clearance anywhere in Vermont' answers the question, and
        re-deriving it means scanning every store in the state.
        """
        c = cache(tmp_path)
        assert c.put_state("999", "VT", []) is True
        assert c.get_state("999", "VT") == []

    def test_it_survives_a_restart(self, tmp_path):
        cache(tmp_path).put_state("999", "TX", [{"storeId": "1"}])
        assert cache(tmp_path).get_state("999", "TX") == [{"storeId": "1"}]

    def test_an_expired_entry_is_not_served(self, tmp_path, monkeypatch):
        c = cache(tmp_path)
        c.put_state("999", "TX", [{"storeId": "1"}])
        real = time.time
        monkeypatch.setattr(time, "time", lambda: real() + 9 * 3600)
        assert c.get_state("999", "TX") is None

    def test_unreadable_state_is_not_served(self, tmp_path):
        c = cache(tmp_path)
        c.put_state("999", "TX", [{"storeId": "1"}])
        with open(c._path("999", "TX"), "w") as fh:
            fh.write("{ truncated")
        assert c.get_state("999", "TX") is None

    def test_disabled_cache_stores_nothing(self, tmp_path):
        c = cache(tmp_path, enabled=False)
        assert c.put_state("999", "TX", [{"storeId": "1"}]) is False
        assert c.get_state("999", "TX") is None


class TestScanAllReusesStateScans:
    def test_pairs_skip_the_states_already_answered(self, tmp_path):
        """The point of the whole design: Texas is not scanned twice."""
        pairs = itemscan_cache.pairs_excluding(STORES, ["TX"])
        assert {p["storeId"] for p in pairs} == {"3", "4"}

    def test_skipping_nothing_scans_everything(self, tmp_path):
        pairs = itemscan_cache.pairs_excluding(STORES, [])
        assert len(pairs) == 4

    def test_pairs_carry_the_zip_the_scanner_needs(self):
        pairs = itemscan_cache.pairs_excluding(STORES, ["CA", "NY"])
        assert all(p.get("zipCode") for p in pairs)

    def test_cached_states_reports_only_what_is_fresh(self, tmp_path):
        c = cache(tmp_path)
        c.put_state("999", "TX", [{"storeId": "1"}])
        got = c.cached_states("999", itemscan_cache.all_states(STORES))
        assert set(got) == {"TX"}

    def test_a_scan_files_its_rows_by_state(self, tmp_path):
        c = cache(tmp_path)
        rows = [{"storeId": "1", "v": "a"}, {"storeId": "3", "v": "b"}]
        smap = itemscan_cache.store_state_map(STORES)
        c.put_rows_by_state("999", rows, smap, ["TX", "CA"])
        assert c.get_state("999", "TX") == [{"storeId": "1", "v": "a"}]
        assert c.get_state("999", "CA") == [{"storeId": "3", "v": "b"}]

    def test_a_covered_state_with_no_hits_is_still_recorded(self, tmp_path):
        """
        Otherwise the next scan-all pays for that state again to learn the same
        nothing.
        """
        c = cache(tmp_path)
        smap = itemscan_cache.store_state_map(STORES)
        c.put_rows_by_state("999", [{"storeId": "1"}], smap, ["TX", "NY"])
        assert c.get_state("999", "NY") == []

    def test_rows_from_states_not_covered_are_not_filed(self, tmp_path):
        """A row from outside the declared scope would fabricate coverage."""
        c = cache(tmp_path)
        smap = itemscan_cache.store_state_map(STORES)
        c.put_rows_by_state("999", [{"storeId": "3"}], smap, ["TX"])
        assert c.get_state("999", "CA") is None

    def test_the_store_map_covers_every_store(self):
        smap = itemscan_cache.store_state_map(STORES)
        assert smap == {"1": "TX", "2": "TX", "3": "CA", "4": "NY"}


class TestFreshness:
    def test_it_expires_at_the_clearance_boundary(self):
        """
        A price from before the drop is not a stale answer, it is a wrong one --
        so this uses the same boundary as everything else rather than its own
        timer.
        """
        import inspect

        src = inspect.getsource(itemscan_cache.ItemScanCache.put_state)
        assert "result_cache.ttl_seconds" in src

    def test_purge_removes_expired_entries(self, tmp_path, monkeypatch):
        c = cache(tmp_path)
        c.put_state("999", "TX", [{"storeId": "1"}])
        assert c.purge_expired() == 0
        real = time.time
        monkeypatch.setattr(time, "time", lambda: real() + 9 * 3600)
        assert c.purge_expired() == 1
