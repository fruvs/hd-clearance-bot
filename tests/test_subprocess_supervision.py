"""
Tests for the managed subprocess runner.

The supervision loop polls ``proc.poll()`` and samples memory; it does not read
the child's pipes. Without a drainer, a child that writes more than one pipe
buffer (64 KiB) blocks forever in ``write()``, the loop spins until the timeout
fires, and a healthy scan is SIGTERMed and reported as a timeout -- after
burning its whole timeout budget, which for stockcheck is an hour.

That is not a hypothetical: every scanner here logs progress to stdout/stderr,
and a store scan covers tens of thousands of products.
"""

import sys
import time


import utils


def _child(code: str) -> list[str]:
    return [sys.executable, "-c", code]


class TestPipeDraining:
    def test_large_stdout_does_not_deadlock(self):
        """The regression: 2 MB of stdout must not wedge the child."""
        result = utils.run_managed_subprocess(
            _child("import sys; sys.stdout.write('x' * 2_000_000)"), timeout=30
        )
        assert result["timed_out"] is False, "child blocked on a full stdout pipe"
        assert result["returncode"] == 0
        assert result["exit_reason"] == "completed"

    def test_large_stderr_does_not_deadlock(self):
        """stderr fills independently of stdout and deadlocks just the same."""
        result = utils.run_managed_subprocess(
            _child("import sys; sys.stderr.write('e' * 2_000_000)"), timeout=30
        )
        assert result["timed_out"] is False
        assert result["returncode"] == 0

    def test_both_streams_at_once(self):
        result = utils.run_managed_subprocess(
            _child(
                "import sys\n"
                "sys.stdout.write('o' * 1_000_000)\n"
                "sys.stderr.write('e' * 1_000_000)\n"
            ),
            timeout=30,
        )
        assert result["timed_out"] is False
        assert result["returncode"] == 0

    def test_large_output_completes_promptly(self):
        """
        Not just 'eventually'. The bug's signature was taking the entire
        timeout, so assert we finish far inside it.
        """
        start = time.monotonic()
        result = utils.run_managed_subprocess(
            _child("import sys; sys.stdout.write('x' * 2_000_000)"), timeout=30
        )
        assert result["timed_out"] is False
        assert time.monotonic() - start < 10


class TestOutputRetention:
    def test_small_output_is_returned_verbatim(self):
        result = utils.run_managed_subprocess(_child("print('hello scanner')"), timeout=30)
        assert "hello scanner" in result["stdout"]

    def test_stderr_is_captured_separately(self):
        result = utils.run_managed_subprocess(
            _child("import sys; sys.stderr.write('a warning')"), timeout=30
        )
        assert "a warning" in result["stderr"]
        assert "a warning" not in result["stdout"]

    def test_output_is_capped_but_marked(self):
        """
        Retention is bounded so a chatty scanner cannot OOM the bot, and the
        truncation is visible rather than silent.
        """
        result = utils.run_managed_subprocess(
            _child("import sys; sys.stdout.write('x' * 2_000_000)"), timeout=30
        )
        assert len(result["stdout"]) < 2_000_000
        assert "truncated" in result["stdout"]

    def test_head_and_tail_both_survive_truncation(self):
        """A log truncated to only its beginning loses the actual failure."""
        code = (
            "import sys\n"
            "sys.stdout.write('FIRST_MARKER')\n"
            "sys.stdout.write('x' * 2_000_000)\n"
            "sys.stdout.write('LAST_MARKER')\n"
        )
        result = utils.run_managed_subprocess(_child(code), timeout=30)
        assert "FIRST_MARKER" in result["stdout"]
        assert "LAST_MARKER" in result["stdout"]


class TestTimeoutStillWorks:
    def test_a_genuinely_hung_child_is_killed(self):
        """Draining must not defeat the timeout it was masking."""
        start = time.monotonic()
        result = utils.run_managed_subprocess(_child("import time; time.sleep(120)"), timeout=3)
        elapsed = time.monotonic() - start
        assert result["timed_out"] is True
        assert result["exit_reason"] == "timed_out"
        assert elapsed < 30

    def test_nonzero_exit_is_reported(self):
        result = utils.run_managed_subprocess(_child("raise SystemExit(3)"), timeout=30)
        assert result["returncode"] == 3
        assert result["exit_reason"] == "exit_3"
        assert result["timed_out"] is False

    def test_spawn_failure_is_reported_not_raised(self):
        result = utils.run_managed_subprocess(["/nonexistent/binary/xyzzy"], timeout=10)
        assert result["exit_reason"] == "spawn_failed"
        assert result["returncode"] == -1


class TestSupervisionIsolation:
    def test_does_not_run_on_the_default_executor(self):
        """
        Scan supervision holds its thread for the whole scan (up to an hour).
        On asyncio's default executor -- shared with discord.py and the
        watchlist batch path, and capped at min(32, cpu+4) -- a burst of
        /getdeals would starve unrelated work and cap real scan concurrency
        below the scheduler's configured worker count.
        """
        assert utils._subproc_executor is not None
        names = set()

        def _capture():
            import threading

            names.add(threading.current_thread().name)

        fut = utils._subproc_executor.submit(_capture)
        fut.result(timeout=10)
        assert any(n.startswith("subproc-supervisor") for n in names)

    def test_pool_is_at_least_as_wide_as_the_scheduler(self):
        """
        A supervision pool narrower than the scheduler's worker count silently
        caps concurrency at the pool size instead of the configured one.
        """
        import scan_scheduler
        from browser_capacity import BrowserCapacityManager

        scheduler = scan_scheduler.AdaptiveScanScheduler(BrowserCapacityManager())
        assert utils._SUBPROC_EXECUTOR_MAX_WORKERS >= scheduler.worker_count


class TestCleanup:
    def test_cleanup_paths_are_removed(self, tmp_path):
        doomed = tmp_path / "artifact.jsonl"
        doomed.write_text("scratch")
        utils.run_managed_subprocess(
            _child("pass"), timeout=30, cleanup_paths=[str(doomed)]
        )
        assert not doomed.exists()

    def test_missing_cleanup_path_is_not_an_error(self, tmp_path):
        result = utils.run_managed_subprocess(
            _child("pass"), timeout=30, cleanup_paths=[str(tmp_path / "never_written")]
        )
        assert result["returncode"] == 0
