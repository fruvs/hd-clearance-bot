"""
Tests for scan deduplication and caching.

The scheduler exists to stop two users triggering the same expensive scan
twice -- a nationwide `/iteminfo` touches ~2,000 stores. It was silently doing
nothing.

`make_runtime_file_path()` appends a fresh uuid4 to every output path, and the
cache key stripped `--out` but not `--summary-out` or `--failed-pairs-out`. One
unstripped UUID path makes the key unique on every call, so neither the TTL
cache nor the in-flight dedup could ever fire -- not even for one user running
the identical scan twice.
"""

import sys

import pytest

import scan_scheduler as ss


def _cmd(user="alice", item="306307816", *, out=None, summary=None, failed=None, extra=None):
    cmd = [sys.executable, "itemsearchworking.py", "--item", item, "--user-id", user,
           "--out", out or f"/run-artifacts/{user}_out_{id(user)}.jsonl",
           "--summary-out", summary or f"/run-artifacts/{user}_sum_{id(user)}.json",
           "--failed-pairs-out", failed or f"/run-artifacts/{user}_fail_{id(user)}.json"]
    if extra:
        cmd += extra
    return cmd


class TestCacheKeyNormalisation:
    def test_two_users_same_scan_share_a_key(self):
        """The whole point: identical work must dedupe across users."""
        a = _cmd("alice", out="/run-artifacts/a1.jsonl", summary="/run-artifacts/a2.json", failed="/run-artifacts/a3.json")
        b = _cmd("bob", out="/run-artifacts/b1.jsonl", summary="/run-artifacts/b2.json", failed="/run-artifacts/b3.json")
        assert ss._cache_key(a) == ss._cache_key(b)

    def test_same_user_repeat_scan_hits_cache(self):
        a = _cmd("alice", out="/run-artifacts/x1.jsonl", summary="/run-artifacts/x2.json", failed="/run-artifacts/x3.json")
        b = _cmd("alice", out="/run-artifacts/y1.jsonl", summary="/run-artifacts/y2.json", failed="/run-artifacts/y3.json")
        assert ss._cache_key(a) == ss._cache_key(b)

    @pytest.mark.parametrize("flag", ["--out", "--summary-out", "--failed-pairs-out"])
    def test_every_output_path_flag_is_stripped(self, flag):
        """A single unstripped UUID-bearing path defeats the entire mechanism."""
        assert flag in ss._USER_SPECIFIC_FLAGS

    def test_no_runtime_path_survives_normalisation(self):
        norm = ss._normalize_cmd(_cmd("alice"))
        leaked = [a for a in norm if "/run-artifacts/" in a]
        assert not leaked, f"per-request paths leaked into the cache key: {leaked}"

    def test_different_items_do_not_share_a_key(self):
        """Dedupe must not be so aggressive it merges genuinely different work."""
        assert ss._cache_key(_cmd(item="111")) != ss._cache_key(_cmd(item="222"))

    def test_different_scope_does_not_share_a_key(self):
        assert ss._cache_key(_cmd()) != ss._cache_key(_cmd(extra=["--scan-all"]))

    def test_store_scope_is_part_of_the_key(self):
        assert ss._cache_key(_cmd(extra=["--storeid", "1254"])) != \
               ss._cache_key(_cmd(extra=["--storeid", "1236"]))


class TestArtifactReplay:
    """
    A follower gets unique paths of its own, so it must receive copies of every
    artifact the leader produced. Replaying only --out would hand callers a
    summary path that was never written.
    """

    def test_capture_reads_all_three_artifacts(self, tmp_path):
        out, summary, failed = tmp_path / "o.jsonl", tmp_path / "s.json", tmp_path / "f.json"
        out.write_text("OUT"); summary.write_text("SUMMARY"); failed.write_text("FAILED")
        captured = ss._capture_artifacts(_cmd(out=str(out), summary=str(summary), failed=str(failed)))
        assert captured["--out"] == b"OUT"
        assert captured["--summary-out"] == b"SUMMARY"
        assert captured["--failed-pairs-out"] == b"FAILED"

    def test_replay_writes_all_three_to_the_followers_paths(self, tmp_path):
        artifacts = {"--out": b"OUT", "--summary-out": b"SUMMARY", "--failed-pairs-out": b"FAILED"}
        out, summary, failed = tmp_path / "o2.jsonl", tmp_path / "s2.json", tmp_path / "f2.json"
        ss._replay_artifacts(_cmd(out=str(out), summary=str(summary), failed=str(failed)), artifacts)
        assert out.read_bytes() == b"OUT"
        assert summary.read_bytes() == b"SUMMARY"
        assert failed.read_bytes() == b"FAILED"

    def test_replay_of_empty_artifacts_is_a_noop(self, tmp_path):
        ss._replay_artifacts(_cmd(out=str(tmp_path / "none.jsonl")), {})
        assert not (tmp_path / "none.jsonl").exists()

    def test_capture_tolerates_missing_files(self, tmp_path):
        """A scan that failed before writing its summary must not raise here."""
        out = tmp_path / "only_out.jsonl"; out.write_text("OUT")
        captured = ss._capture_artifacts(
            _cmd(out=str(out), summary=str(tmp_path / "absent.json"), failed=str(tmp_path / "gone.json"))
        )
        assert captured == {"--out": b"OUT"}

    def test_round_trip_leader_to_follower(self, tmp_path):
        """End to end: what the leader wrote is what the follower receives."""
        lo, lsum, lfail = tmp_path / "lo", tmp_path / "ls", tmp_path / "lf"
        for f, txt in ((lo, "results"), (lsum, "summary"), (lfail, "failures")):
            f.write_text(txt)
        artifacts = ss._capture_artifacts(_cmd("leader", out=str(lo), summary=str(lsum), failed=str(lfail)))

        fo, fsum, ffail = tmp_path / "fo", tmp_path / "fs", tmp_path / "ff"
        ss._replay_artifacts(_cmd("follower", out=str(fo), summary=str(fsum), failed=str(ffail)), artifacts)
        assert fo.read_text() == "results"
        assert fsum.read_text() == "summary"
        assert ffail.read_text() == "failures"


class TestPositionalArtifacts:
    """
    Not every scanner names its output with a flag.

    stockcheck.py derives both of its output files from --user-id alone, and
    --user-id is deliberately stripped from the cache key so that a crowd all
    running /getdeals on the same store does the work once. The consequence was
    that two users shared a cache key but not an output path: the follower got
    returncode 0 with nothing on disk, /getdeals read that as "No Clearance
    Items Found", and charged the user a weekly quota slot for it.

    Positional artifacts close that gap -- leader's output_paths[i] becomes
    follower's output_paths[i].
    """

    def test_capture_reads_paths_with_no_flag(self, tmp_path):
        signals = tmp_path / "alice.signals.1710.jsonl"
        signals.write_text("SIGNALS")
        captured = ss._capture_artifacts(["stockcheck.py"], [str(signals)])
        assert captured == {"#pos0": b"SIGNALS"}

    def test_replay_writes_to_the_followers_own_paths(self, tmp_path):
        leader_stock = tmp_path / "alice.stockcheck.1710.jsonl"
        leader_signals = tmp_path / "alice.signals.1710.jsonl"
        leader_stock.write_text("ALL"); leader_signals.write_text("CLEARANCE")
        artifacts = ss._capture_artifacts(
            ["stockcheck.py"], [str(leader_stock), str(leader_signals)]
        )

        bob_stock = tmp_path / "bob.stockcheck.1710.jsonl"
        bob_signals = tmp_path / "bob.signals.1710.jsonl"
        ss._replay_artifacts(["stockcheck.py"], artifacts, [str(bob_stock), str(bob_signals)])

        assert bob_stock.read_text() == "ALL"
        assert bob_signals.read_text() == "CLEARANCE"

    def test_the_follower_gets_a_non_empty_signals_file(self, tmp_path):
        """
        The exact production symptom: /getdeals checks os.path.exists() and
        getsize() on the signals file and reports "No Clearance Items Found"
        when it is missing or empty.
        """
        leader = tmp_path / "alice.signals.1710.jsonl"
        leader.write_text('{"itemId":"306307816","type":"clearance"}\n')
        artifacts = ss._capture_artifacts(["stockcheck.py"], [str(leader)])

        follower = tmp_path / "bob.signals.1710.jsonl"
        ss._replay_artifacts(["stockcheck.py"], artifacts, [str(follower)])

        assert follower.exists()
        assert follower.stat().st_size > 0

    def test_flag_and_positional_artifacts_coexist(self, tmp_path):
        out = tmp_path / "o.jsonl"; out.write_text("OUT")
        derived = tmp_path / "derived.jsonl"; derived.write_text("DERIVED")
        cmd = _cmd(out=str(out))
        captured = ss._capture_artifacts(cmd, [str(derived)])
        assert captured["--out"] == b"OUT"
        assert captured["#pos0"] == b"DERIVED"

    def test_missing_positional_output_is_tolerated(self, tmp_path):
        """A scan that produced no signals writes no file; that is not an error."""
        captured = ss._capture_artifacts(["stockcheck.py"], [str(tmp_path / "absent.jsonl")])
        assert captured == {}

    def test_replay_without_declared_paths_is_a_noop(self, tmp_path):
        """A caller that declares nothing must not crash on a leader that did."""
        ss._replay_artifacts(["stockcheck.py"], {"#pos0": b"DATA"}, None)

    def test_extra_leader_artifacts_do_not_overflow(self, tmp_path):
        """Leader declared two outputs, follower one: no IndexError."""
        only = tmp_path / "one.jsonl"
        ss._replay_artifacts(
            ["stockcheck.py"], {"#pos0": b"A", "#pos1": b"B"}, [str(only)]
        )
        assert only.read_bytes() == b"A"
