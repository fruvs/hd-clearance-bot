"""
End-to-end behaviour of the scan scheduler under a burst of concurrent users.

The interesting failures here only appear *under* load, which is why they
survived: with one user at a time, dedup never fires and everything looks
correct.

The case that matters is the thundering herd -- a crowd all running /getdeals
on the same store at once. Deduplicating it is the single most valuable thing
this scheduler does, and it was also where the worst bug lived: the follower
received the leader's returncode 0 but never received the leader's *files*, so
/getdeals reported "No Clearance Items Found" and charged a weekly quota slot.

Measured with 50 simulated users on one store: 49 of 50 got success-with-no-data
before the fix, 50 of 50 after.

These tests run a stand-in scanner that mimics stockcheck's argv shape and its
output-file naming (both derived from --user-id), because that naming is the
whole reason the bug existed.
"""

import asyncio
import os
import sys
import textwrap

import pytest

import scan_scheduler as ss
from browser_capacity import BrowserCapacityManager

FAKE_SCANNER = textwrap.dedent(
    """
    import argparse, os, time
    p = argparse.ArgumentParser()
    p.add_argument("--store-id", required=True)
    p.add_argument("--user-id", required=True)
    p.add_argument("--outdir", required=True)
    p.add_argument("--duration", type=float, default=0.2)
    a = p.parse_args()
    time.sleep(a.duration)
    # Exactly how stockcheck names its outputs: from --user-id and --store-id.
    for suffix in ("stockcheck", "signals"):
        path = os.path.join(a.outdir, f"{a.user_id}.{suffix}.{a.store_id}.jsonl")
        with open(path, "w") as f:
            f.write('{"itemId":"1"}\\n')
    print("scanned", a.store_id)
    """
)


@pytest.fixture
def scanner(tmp_path):
    script = tmp_path / "fake_stockcheck.py"
    script.write_text(FAKE_SCANNER)
    outdir = tmp_path / "out"
    outdir.mkdir()
    return script, outdir


def _job(script, outdir, user, store, duration=0.2):
    cmd = [
        sys.executable, str(script),
        "--store-id", store,
        "--user-id", user,
        "--outdir", str(outdir),
        "--duration", str(duration),
    ]
    outputs = [
        str(outdir / f"{user}.stockcheck.{store}.jsonl"),
        str(outdir / f"{user}.signals.{store}.jsonl"),
    ]
    return cmd, outputs


async def _run_burst(scanner, users, stores, *, declare_outputs=True):
    script, outdir = scanner
    scheduler = ss.AdaptiveScanScheduler(BrowserCapacityManager())
    await scheduler.start()
    try:
        async def one(index):
            user = f"user{index}"
            store = str(1000 + (index % stores))
            cmd, outputs = _job(script, outdir, user, store)
            result = await scheduler.submit(
                cmd=cmd,
                user_id=user,
                priority="interactive",
                timeout=60,
                output_paths=outputs if declare_outputs else None,
            )
            got_files = all(os.path.exists(p) and os.path.getsize(p) > 0 for p in outputs)
            return result, got_files

        return await asyncio.gather(*(one(i) for i in range(users)))
    finally:
        await scheduler.stop()


class TestThunderingHerd:
    """Many users, one store -- the case /getdeals actually sees."""

    def test_every_user_receives_their_output_files(self, scanner):
        results = asyncio.run(_run_burst(scanner, users=20, stores=1))
        missing = [i for i, (_, got) in enumerate(results) if not got]
        assert not missing, (
            f"{len(missing)} of {len(results)} users got a result with no output file; "
            "that surfaces to them as 'No Clearance Items Found'"
        )

    def test_the_work_happens_once(self, scanner):
        """If it did not dedupe, the herd would be 20 full store scans."""
        results = asyncio.run(_run_burst(scanner, users=20, stores=1))
        followers = sum(
            1 for r, _ in results if r.get("dedup_follower") or r.get("cache_hit")
        )
        assert followers >= len(results) - 1

    def test_everyone_reports_success(self, scanner):
        results = asyncio.run(_run_burst(scanner, users=20, stores=1))
        assert all(r.get("returncode") == 0 for r, _ in results)

    def test_declaring_no_outputs_is_what_broke_it(self, scanner):
        """
        Pins the mechanism, so the fix cannot be quietly undone by dropping
        output_paths at a call site: without the declaration the followers get
        returncode 0 and an empty directory.
        """
        results = asyncio.run(_run_burst(scanner, users=8, stores=1, declare_outputs=False))
        with_files = sum(1 for _, got in results if got)
        assert all(r.get("returncode") == 0 for r, _ in results)
        assert with_files < len(results)


class TestMixedLoad:
    def test_several_stores_still_serve_everyone(self, scanner):
        results = asyncio.run(_run_burst(scanner, users=20, stores=4))
        assert all(got for _, got in results)

    def test_all_distinct_stores_serve_everyone(self, scanner):
        """No dedup available; every job must genuinely run and produce files."""
        results = asyncio.run(_run_burst(scanner, users=12, stores=12))
        assert all(got for _, got in results)
        assert all(r.get("returncode") == 0 for r, _ in results)

    def test_distinct_work_is_not_wrongly_deduped(self, scanner):
        """Dedup must not be so eager it merges different stores."""
        results = asyncio.run(_run_burst(scanner, users=12, stores=12))
        followers = sum(
            1 for r, _ in results if r.get("dedup_follower") or r.get("cache_hit")
        )
        assert followers == 0


class TestCapacityGuards:
    def test_supervision_pool_is_not_the_bottleneck(self):
        scheduler = ss.AdaptiveScanScheduler(BrowserCapacityManager())
        import utils

        assert utils._SUBPROC_EXECUTOR_MAX_WORKERS >= scheduler.worker_count

    def test_per_user_concurrency_is_bounded(self):
        """One user must not be able to occupy the whole scheduler."""
        scheduler = ss.AdaptiveScanScheduler(BrowserCapacityManager())
        assert 1 <= scheduler.max_jobs_per_user < scheduler.worker_count * 4
