"""
Watchlist monitoring must not rescan the same item once per watcher.

Several users watching the same item at the same store need one scan; only the
notification differs, because each user has their own previously-seen prices.
monitor_watchlist already computed that grouping -- `unique_queries`, with the
comment "same item+store only needs one API call" -- but the API path ignored it
and scanned every row. A popular item watched by twenty people cost twenty
identical scans every ten minutes, forever.

The fix keeps every row for one (item, store) inside a single batch. Batches run
their rows concurrently, so the first submission becomes the scheduler's leader
and the rest attach as in-flight dedup followers. Split across batches they run
sequentially and only collide if the second lands inside the 60s result cache.
"""

import os
import sys

import pytest

for _key, _value in {
    "TOKEN": "test-token",
    "PORT": "5000",
    "BASE_URL": "http://localhost:5000",
    "LOG_TO_CONSOLE": "0",
}.items():
    os.environ.setdefault(_key, _value)

import bot  # noqa: E402
import scan_scheduler as ss  # noqa: E402


def _rows(users, pairs):
    """`users` watchers across `pairs` distinct item/store combinations."""
    return [
        {"item_id": f"item{p}", "store_id": str(1000 + p), "user_id": f"u{u}"}
        for u in range(users)
        for p in range(pairs)
    ]


def _scan_cmd(row):
    """The command monitor_watchlist builds for one row."""
    unique_id = f"{row['user_id']}-{row['item_id']}-{row['store_id']}"
    return [
        sys.executable, bot.ITEMSEARCH_SCRIPT,
        "--item", row["item_id"],
        "--storeid", row["store_id"],
        "--user-id", unique_id,
        "--out", f"/run-artifacts/{unique_id}.jsonl",
    ]


class TestGroupsStayTogether:
    def test_no_group_is_split_across_batches(self):
        """A split group runs sequentially and loses the in-flight dedup."""
        rows = _rows(users=3, pairs=4)
        batch_of = {}
        for index, batch in enumerate(bot._watchlist_batches(rows, 6)):
            for row in batch:
                key = (row["item_id"], row["store_id"])
                assert batch_of.setdefault(key, index) == index, (
                    f"{key} was split across batches; its duplicates cannot dedupe"
                )

    def test_every_row_is_emitted_exactly_once(self):
        """Grouping must not drop or duplicate anyone's watch entry."""
        rows = _rows(users=3, pairs=5)
        emitted = [row for batch in bot._watchlist_batches(rows, 4) for row in batch]
        assert len(emitted) == len(rows)
        assert {id(r) for r in emitted} == {id(r) for r in rows}

    def test_a_group_larger_than_the_batch_size_stays_whole(self):
        """
        Deliberately oversized. Those rows collapse onto one scan, so the real
        concurrency cost is one job -- splitting them would cost several.
        """
        rows = [
            {"item_id": "hot", "store_id": "1710", "user_id": f"u{i}"}
            for i in range(10)
        ]
        batches = list(bot._watchlist_batches(rows, 3))
        assert len(batches) == 1
        assert len(batches[0]) == 10

    def test_distinct_pairs_still_respect_the_concurrency_limit(self):
        rows = [
            {"item_id": f"i{i}", "store_id": str(1000 + i), "user_id": "u0"}
            for i in range(12)
        ]
        assert all(len(b) <= 4 for b in bot._watchlist_batches(rows, 4))

    def test_empty_input_yields_nothing(self):
        assert list(bot._watchlist_batches([], 6)) == []


class TestTheGroupingActuallyDedupes:
    """
    Co-locating rows only helps if the resulting commands share a cache key.
    That depends on --user-id and --out being stripped, which is exactly what
    the scheduler does -- so assert the round trip rather than trusting it.
    """

    def test_same_pair_different_users_share_a_cache_key(self):
        a = {"item_id": "306307816", "store_id": "1710", "user_id": "alice"}
        b = {"item_id": "306307816", "store_id": "1710", "user_id": "bob"}
        assert ss._cache_key(_scan_cmd(a)) == ss._cache_key(_scan_cmd(b))

    def test_different_item_does_not_share_a_cache_key(self):
        a = {"item_id": "306307816", "store_id": "1710", "user_id": "alice"}
        b = {"item_id": "100375213", "store_id": "1710", "user_id": "alice"}
        assert ss._cache_key(_scan_cmd(a)) != ss._cache_key(_scan_cmd(b))

    def test_different_store_does_not_share_a_cache_key(self):
        a = {"item_id": "306307816", "store_id": "1710", "user_id": "alice"}
        b = {"item_id": "306307816", "store_id": "1254", "user_id": "alice"}
        assert ss._cache_key(_scan_cmd(a)) != ss._cache_key(_scan_cmd(b))

    def test_the_output_path_is_replayed_to_each_watcher(self):
        """--out is a declared artifact, so followers receive the results file."""
        assert "--out" in ss._OUTPUT_PATH_FLAGS

    @pytest.mark.parametrize("users,pairs", [(3, 4), (20, 1), (5, 5)])
    def test_scans_drop_to_the_number_of_distinct_pairs(self, users, pairs):
        rows = _rows(users=users, pairs=pairs)
        distinct = {ss._cache_key(_scan_cmd(r)) for r in rows}
        assert len(distinct) == pairs
        assert len(rows) == users * pairs
