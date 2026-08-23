import asyncio
import hashlib
import logging
import os
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Optional

from browser_capacity import BrowserCapacityManager, command_requested_browsers, with_multi_browser
from utils import run_managed_subprocess_async

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helpers for cache key normalisation
# ---------------------------------------------------------------------------
# These flags carry per-request values (user id, output paths) that don't
# affect the logical scan.  Stripping them lets us detect duplicate work.
#
# Every one of these must be listed. make_runtime_file_path() appends a fresh
# uuid4 to each path, so a single unstripped path flag makes the cache key
# unique on every call -- which silently disabled both the TTL cache and the
# in-flight dedup entirely, including for the same user running the same scan
# twice. --summary-out and --failed-pairs-out were missing.
_USER_SPECIFIC_FLAGS = frozenset({
    "--user-id", "--out", "--summary-out", "--failed-pairs-out",
})

# Output artifacts a follower/cache-hit must be given copies of. Replaying only
# --out would leave callers that read the summary or failed-pairs file staring
# at a path that was never written.
_OUTPUT_PATH_FLAGS = ("--out", "--summary-out", "--failed-pairs-out")

# Prefix for artifacts declared positionally via submit(output_paths=...).
#
# Not every scanner names its output with a flag. stockcheck.py derives its two
# output files from --user-id alone:
#
#     {user_id}.stockcheck.{store_id}.jsonl
#     {user_id}.signals.{store_id}.jsonl
#
# --user-id is stripped from the cache key (deliberately -- cross-user dedup of
# the same store is the single most valuable thing this scheduler does when a
# crowd runs /getdeals at once). So two users scanning one store share a key,
# but their output files do NOT share a path, and neither flag-based capture
# nor flag-based replay can see them. The follower got returncode 0 with no file
# on disk, which /getdeals reports as "No Clearance Items Found" -- and then
# charges the user a weekly quota slot for it.
#
# Callers whose outputs aren't flag-derived declare them via output_paths, and
# they are captured and replayed by position: leader's output_paths[i] becomes
# follower's output_paths[i].
_POSITIONAL_ARTIFACT_PREFIX = "#pos"


def _normalize_cmd(cmd: list[str]) -> tuple[str, ...]:
    """Strip user-specific flags+values so identical scans share a key."""
    normalized: list[str] = []
    skip_next = False
    for arg in cmd:
        if skip_next:
            skip_next = False
            continue
        if arg in _USER_SPECIFIC_FLAGS:
            skip_next = True
            continue
        normalized.append(arg)
    return tuple(normalized)


def _capture_artifacts(cmd: list[str], output_paths: Optional[list[str]] = None) -> dict:
    """Read every output file this scan produced, keyed by flag or by position."""
    captured = {}
    for flag in _OUTPUT_PATH_FLAGS:
        path = _extract_flag(cmd, flag)
        if not path:
            continue
        data = _read_bytes(path)
        if data is not None:
            captured[flag] = data
    for idx, path in enumerate(output_paths or []):
        if not path:
            continue
        data = _read_bytes(path)
        if data is not None:
            captured[f"{_POSITIONAL_ARTIFACT_PREFIX}{idx}"] = data
    return captured


def _replay_artifacts(
    cmd: list[str], artifacts: dict, output_paths: Optional[list[str]] = None
) -> None:
    """
    Write a leader's captured outputs to this caller's own paths.

    Each request gets unique paths, so a follower must receive copies of all of
    them -- not just --out. Callers read the summary and failed-pairs files too,
    and handing them a path that was never written turns a cache hit into a
    confusing downstream failure.

    Positional artifacts (see _POSITIONAL_ARTIFACT_PREFIX) are matched by index
    against this caller's own ``output_paths``.
    """
    if not artifacts:
        return
    paths = list(output_paths or [])
    for key, data in artifacts.items():
        if data is None:
            continue
        if key.startswith(_POSITIONAL_ARTIFACT_PREFIX):
            try:
                idx = int(key[len(_POSITIONAL_ARTIFACT_PREFIX):])
            except ValueError:
                continue
            if idx < len(paths) and paths[idx]:
                _write_bytes(paths[idx], data)
            continue
        path = _extract_flag(cmd, key)
        if path:
            _write_bytes(path, data)


def _cache_key(cmd: list[str]) -> str:
    norm = _normalize_cmd(cmd)
    return hashlib.sha256(" ".join(norm).encode()).hexdigest()[:20]


def _extract_flag(cmd: list[str], flag: str) -> Optional[str]:
    """Return the value after *flag* in *cmd*, or None."""
    try:
        idx = cmd.index(flag)
        return cmd[idx + 1] if idx + 1 < len(cmd) else None
    except ValueError:
        return None


def _read_bytes(path: str) -> Optional[bytes]:
    try:
        with open(path, "rb") as f:
            return f.read()
    except OSError:
        return None


def _write_bytes(path: str, data: bytes) -> bool:
    try:
        with open(path, "wb") as f:
            f.write(data)
        return True
    except OSError as exc:
        logger.warning("Failed to write cached output to %s: %s", path, exc)
        return False


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------
@dataclass
class ScanJob:
    cmd: list[str]
    user_id: str
    priority: str
    timeout: int
    cwd: Optional[str]
    cleanup_paths: Optional[list[str]]
    requested_browsers: int
    allow_partial_browsers: bool
    future: asyncio.Future


@dataclass
class _CacheEntry:
    result: dict
    output_content: Optional[bytes]          # legacy: --out only
    created_at: float
    artifacts: dict = field(default_factory=dict)  # flag -> bytes


@dataclass
class _InflightScan:
    """Tracks a scan that is currently being executed by a worker."""
    future: asyncio.Future
    content_ready: asyncio.Event = field(default_factory=asyncio.Event)
    output_content: Optional[bytes] = None
    artifacts: dict = field(default_factory=dict)  # flag -> bytes


# ---------------------------------------------------------------------------
# Scheduler
# ---------------------------------------------------------------------------
class AdaptiveScanScheduler:
    def __init__(self, capacity_manager: BrowserCapacityManager) -> None:
        self.capacity = capacity_manager
        self.interactive_queue: asyncio.Queue[ScanJob] = asyncio.Queue()
        self.background_queue: asyncio.Queue[ScanJob] = asyncio.Queue()
        self.max_jobs_per_user = int(os.getenv("SCAN_MAX_JOBS_PER_USER", "4"))
        self.worker_count = int(
            os.getenv(
                "SCAN_SCHEDULER_WORKERS",
                str(max(4, min(48, (os.cpu_count() or 8) * 2))),
            )
        )
        self._inflight_by_user: dict[str, int] = defaultdict(int)
        self._inflight_lock = asyncio.Lock()
        self._start_lock = asyncio.Lock()
        self._workers: list[asyncio.Task] = []
        self._weight_pattern = ["interactive", "interactive", "interactive", "background"]
        self._weight_idx = 0
        self._started = False
        self._stop_event = asyncio.Event()

        # Result caching & in-flight dedup
        self._cache_enabled = os.getenv("SCAN_CACHE_ENABLED", "1") == "1"
        self._cache_ttl_secs = float(os.getenv("SCAN_CACHE_TTL_SECS", "60"))
        self._cache_max_entries = int(os.getenv("SCAN_CACHE_MAX_ENTRIES", "256"))
        self._cache: dict[str, _CacheEntry] = {}
        self._inflight_dedup: dict[str, _InflightScan] = {}
        self._capacity_wait_floor_secs = max(
            30.0,
            float(os.getenv("SCAN_CAPACITY_WAIT_FLOOR_SECS", "240")),
        )
        self._capacity_wait_ceiling_secs = max(
            self._capacity_wait_floor_secs,
            float(os.getenv("SCAN_CAPACITY_WAIT_CEILING_SECS", "900")),
        )
        self._capacity_wait_fraction = min(
            1.0,
            max(0.05, float(os.getenv("SCAN_CAPACITY_WAIT_FRACTION", "0.6"))),
        )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    async def start(self) -> None:
        async with self._start_lock:
            if self._started:
                return
            self._stop_event.clear()
            self.capacity.start()
            for idx in range(max(1, self.worker_count)):
                self._workers.append(
                    asyncio.create_task(self._worker_loop(), name=f"scan-scheduler-{idx+1}")
                )
            self._started = True

    async def stop(self) -> None:
        async with self._start_lock:
            if not self._started:
                return
            self._stop_event.set()
            workers = list(self._workers)
            self._workers.clear()
            for worker in workers:
                worker.cancel()
            if workers:
                await asyncio.gather(*workers, return_exceptions=True)
            self.capacity.stop()
            self._started = False

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------
    async def submit(
        self,
        *,
        cmd: list[str],
        user_id: str,
        priority: str,
        timeout: int,
        cwd: Optional[str] = None,
        cleanup_paths: Optional[list[str]] = None,
        requested_browsers: Optional[int] = None,
        allow_partial_browsers: bool = True,
        output_paths: Optional[list[str]] = None,
    ) -> dict:
        await self.start()

        output_paths = list(output_paths or [])

        key: Optional[str] = None

        if self._cache_enabled:
            key = _cache_key(cmd)

            # --- TTL cache hit ---
            entry = self._cache.get(key)
            if entry and (time.monotonic() - entry.created_at) < self._cache_ttl_secs:
                _replay_artifacts(cmd, entry.artifacts, output_paths)
                result = dict(entry.result)
                result["cache_hit"] = True
                logger.info("Cache hit for scan key=%s", key[:8])
                return result

            # --- In-flight dedup ---
            inflight = self._inflight_dedup.get(key)
            if inflight is not None:
                logger.info("Dedup: piggybacking on in-flight scan key=%s", key[:8])
                try:
                    leader_result = await inflight.future
                except Exception:
                    # Leader failed — fall through and queue our own scan.
                    pass
                else:
                    # Wait for the leader to cache the output content.
                    await inflight.content_ready.wait()
                    _replay_artifacts(cmd, inflight.artifacts, output_paths)
                    result = dict(leader_result)
                    result["dedup_follower"] = True
                    return result

        # --- No cache/dedup shortcut → queue the scan ---
        wait_deadline = time.monotonic() + max(30.0, float(timeout))
        while True:
            async with self._inflight_lock:
                if self._inflight_by_user[user_id] < self.max_jobs_per_user:
                    self._inflight_by_user[user_id] += 1
                    break
            if time.monotonic() >= wait_deadline:
                raise RuntimeError("Per-user scan queue limit reached. Please retry in a moment.")
            await asyncio.sleep(0.15)

        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()
        if requested_browsers is None:
            requested_browser_count = command_requested_browsers(cmd) if "--browser" in cmd else 0
        else:
            requested_browser_count = max(0, int(requested_browsers))
        job = ScanJob(
            cmd=list(cmd),
            user_id=user_id or "system",
            priority="background" if priority == "background" else "interactive",
            timeout=max(1, int(timeout)),
            cwd=cwd,
            cleanup_paths=cleanup_paths,
            requested_browsers=requested_browser_count,
            allow_partial_browsers=bool(allow_partial_browsers),
            future=future,
        )

        # Register as in-flight for dedup (before queueing so followers see it)
        inflight_entry: Optional[_InflightScan] = None
        if key:
            inflight_entry = _InflightScan(future=future)
            self._inflight_dedup[key] = inflight_entry

        queue = self.background_queue if job.priority == "background" else self.interactive_queue
        await queue.put(job)

        try:
            result = await future
        except Exception:
            # Signal followers that there's no content to copy.
            if inflight_entry is not None:
                inflight_entry.content_ready.set()
            raise
        finally:
            if key:
                self._inflight_dedup.pop(key, None)

        # Read output content for cache + dedup followers
        artifacts = _capture_artifacts(cmd, output_paths)
        output_bytes = artifacts.get("--out")

        # Notify dedup followers that content is ready
        if inflight_entry is not None:
            inflight_entry.output_content = output_bytes
            inflight_entry.artifacts = artifacts
            inflight_entry.content_ready.set()

        # Cache successful results
        if key and result.get("returncode") == 0:
            self._cache[key] = _CacheEntry(
                result=result,
                output_content=output_bytes,
                created_at=time.monotonic(),
                artifacts=artifacts,
            )
            self._evict_cache()

        return result

    # ------------------------------------------------------------------
    # Cache maintenance
    # ------------------------------------------------------------------
    def _evict_cache(self) -> None:
        """Remove expired and excess cache entries."""
        now = time.monotonic()
        expired = [k for k, v in self._cache.items()
                   if (now - v.created_at) >= self._cache_ttl_secs]
        for k in expired:
            del self._cache[k]
        while len(self._cache) > self._cache_max_entries:
            oldest_key = min(self._cache, key=lambda k: self._cache[k].created_at)
            del self._cache[oldest_key]

    # ------------------------------------------------------------------
    # Per-user inflight tracking
    # ------------------------------------------------------------------
    async def _mark_done(self, user_id: str) -> None:
        async with self._inflight_lock:
            cur = self._inflight_by_user.get(user_id, 0)
            nxt = max(0, cur - 1)
            if nxt == 0:
                self._inflight_by_user.pop(user_id, None)
            else:
                self._inflight_by_user[user_id] = nxt

    def _capacity_wait_timeout_secs(self, job: ScanJob) -> float:
        """
        Allow long-running scans to wait longer for browser slots.

        A fixed 240s cap caused heavy `/iteminfo scanall` jobs to fail under
        slot contention even though the caller had already granted a much
        larger timeout budget. Scale the wait window with the job timeout while
        still bounding it so queue waits cannot grow without limit.
        """
        requested = max(30.0, float(job.timeout))
        scaled = requested * self._capacity_wait_fraction
        return min(
            requested,
            max(
                self._capacity_wait_floor_secs,
                min(scaled, self._capacity_wait_ceiling_secs),
            ),
        )

    # ------------------------------------------------------------------
    # Job selection (weighted interactive-first with race-condition fix)
    # ------------------------------------------------------------------
    async def _next_job(self) -> tuple[asyncio.Queue, ScanJob]:
        while True:
            preferred = self._weight_pattern[self._weight_idx % len(self._weight_pattern)]
            self._weight_idx += 1

            order = (
                [self.interactive_queue, self.background_queue]
                if preferred == "interactive"
                else [self.background_queue, self.interactive_queue]
            )
            for q in order:
                try:
                    return q, q.get_nowait()
                except asyncio.QueueEmpty:
                    continue

            # Both queues empty → wait for the first item from either queue.
            get_i = asyncio.create_task(self.interactive_queue.get())
            get_b = asyncio.create_task(self.background_queue.get())
            done, pending = await asyncio.wait(
                {get_i, get_b}, return_when=asyncio.FIRST_COMPLETED
            )

            # Cancel pending tasks.
            for p in pending:
                p.cancel()
                # Ensure the cancellation is processed so the queue item
                # (if one arrived between wait() returning and cancel())
                # is properly returned to the queue.
                try:
                    await p
                except (asyncio.CancelledError, Exception):
                    pass

            # If both tasks completed before we could cancel, re-queue the
            # one we don't use so it isn't lost.
            if len(done) > 1:
                # Prefer interactive, then background
                if get_i in done:
                    chosen, chosen_q = get_i, self.interactive_queue
                    other, other_q = get_b, self.background_queue
                else:
                    # Shouldn't happen (both in done but get_i not?), but be safe
                    chosen = done.pop()
                    chosen_q = self.interactive_queue if chosen is get_i else self.background_queue
                    other = done.pop()
                    other_q = self.interactive_queue if other is get_i else self.background_queue

                # Put the un-chosen item back
                try:
                    other_q.put_nowait(other.result())
                except Exception:
                    logger.warning("Failed to re-queue item from %s during dual-complete",
                                   "interactive" if other is get_i else "background")
                return chosen_q, chosen.result()

            task = done.pop()
            if task is get_i:
                return self.interactive_queue, task.result()
            return self.background_queue, task.result()

    # ------------------------------------------------------------------
    # Worker loop
    # ------------------------------------------------------------------
    async def _worker_loop(self) -> None:
        while not self._stop_event.is_set():
            queue_ref = None
            job = None
            lease = None
            try:
                queue_ref, job = await self._next_job()
                if job.requested_browsers > 0:
                    lease = await self.capacity.acquire(
                        user_id=job.user_id,
                        requested_slots=job.requested_browsers,
                        timeout_secs=self._capacity_wait_timeout_secs(job),
                        allow_partial=job.allow_partial_browsers,
                    )
                    cmd = with_multi_browser(job.cmd, lease.slots)
                    allocated_slots = lease.slots
                else:
                    cmd = list(job.cmd)
                    allocated_slots = 0
                result = await run_managed_subprocess_async(
                    cmd=cmd,
                    timeout=job.timeout,
                    cwd=job.cwd,
                    cleanup_paths=job.cleanup_paths,
                )
                result["allocated_browser_slots"] = allocated_slots
                result["priority"] = job.priority
                limits = self.capacity.get_limits()
                result["capacity_limits"] = limits
                if lease:
                    self.capacity.release(lease, result.get("max_rss_bytes", 0) or 0)
                    lease = None
                if not job.future.done():
                    job.future.set_result(result)
            except Exception as exc:
                if lease:
                    self.capacity.release(lease)
                    lease = None
                if job and not job.future.done():
                    job.future.set_exception(exc)
            except asyncio.CancelledError:
                if lease:
                    self.capacity.release(lease)
                raise
            finally:
                if queue_ref is not None:
                    queue_ref.task_done()
                if job:
                    await self._mark_done(job.user_id)
