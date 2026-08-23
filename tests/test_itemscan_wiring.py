"""
How the item-lookup cache is wired into the web scan job.

The subtle failures here are silent ones: reading the wrong field name leaves
the cache permanently empty with nothing failing, and refiling a state that was
served from cache overwrites good rows with an empty list.
"""

import inspect

import flask_app


SRC = inspect.getsource(flask_app._run_iteminfo_job)


class TestScopeRules:
    def test_single_store_lookups_are_not_cached(self):
        """
        The cheapest scan there is, and the one people run standing in the
        aisle wanting the number as it is right now.
        """
        assert "scope_state or scope_all" in SRC

    def test_a_state_hit_is_served_without_scanning(self):
        assert "state-hit" in SRC

    def test_a_fully_cached_scan_all_is_served_without_scanning(self):
        assert "scanall-hit" in SRC

    def test_it_reads_the_field_the_job_actually_carries(self):
        """
        The job calls it 'searchterm'. Reading 'item_id' would disable the cache
        entirely while every test and log line still looked healthy.
        """
        assert 'job.get("searchterm")' in SRC
        assert 'job.get("item_id")' not in SRC


class TestScanAllReusesStateWork:
    def test_a_partial_scan_all_narrows_the_pair_list(self):
        """Texas scanned this morning should be work not done, not work repeated."""
        assert "pairs_excluding" in SRC
        assert "--pairs-file" in SRC

    def test_narrowing_drops_the_scan_all_flag(self):
        """Leaving it in would have the scanner ignore the pair list."""
        assert 'c != "--scan-all"' in SRC

    def test_cached_rows_are_merged_into_the_users_results(self):
        """
        The skipped states exist nowhere else in this result, so without the
        merge the user silently gets a partial sheet.
        """
        assert "fresh + cached_rows" in SRC

    def test_states_served_from_cache_are_not_refiled(self):
        """
        They were excluded from the scan, so the output holds nothing for them.
        Filing them anyway would overwrite good cached rows with an empty list.
        """
        assert "s not in reused_states" in SRC

    def test_only_a_successful_scan_is_cached(self):
        i = SRC.index("put_rows_by_state")
        guard = SRC[:i]
        assert "result_rc == 0" in guard
        assert 'result.get("timed_out")' in guard
