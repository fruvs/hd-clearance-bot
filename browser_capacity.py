import asyncio
import logging
import math
import os
import threading
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass
from typing import Optional

logger = logging.getLogger(__name__)

try:
    import psutil  # type: ignore
except Exception:
    psutil = None


MB = 1024 * 1024


def _to_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except Exception:
        return default


def _to_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except Exception:
        return default


def command_requested_browsers(cmd: list[str]) -> int:
    try:
        idx = cmd.index("--multi-browser")
    except ValueError:
        return 1
    try:
        return max(1, int(cmd[idx + 1]))
    except Exception:
        return 1


def with_multi_browser(cmd: list[str], count: int) -> list[str]:
    out = list(cmd)
    count = max(1, int(count))
    if "--multi-browser" in out:
        idx = out.index("--multi-browser")
        if idx + 1 < len(out):
            out[idx + 1] = str(count)
        else:
            out.append(str(count))
    elif "--browser" in out:
        out.extend(["--multi-browser", str(count)])
    return out


@dataclass(frozen=True)
class BrowserLease:
    lease_id: str
    user_id: str
    slots: int
    acquired_at: float


class BrowserCapacityManager:
    """
    Adaptive browser-capacity controller:
    - Keeps memory reserve and CPU headroom
    - Scales up gradually, scales down immediately
    - Applies emergency braking when swap grows under pressure while
      preserving a small liveness floor for critical single-browser work
    """

    def __init__(self) -> None:
        self.reserve_ram_gb = _to_float("BROWSER_RESERVE_RAM_GB", 4.0)
        self.safety_buffer_mb = _to_float("BROWSER_SAFETY_BUFFER_MB", 512.0)
        self.cpu_headroom_pct = _to_float("BROWSER_CPU_HEADROOM_PCT", 20.0)
        self.control_interval_secs = _to_float("BROWSER_CONTROL_INTERVAL_SECS", 3.0)
        self.scale_up_step = _to_int("BROWSER_SCALE_UP_STEP", 2)
        self.max_global = _to_int("BROWSER_MAX_GLOBAL", 256)
        self.max_per_user_hard = _to_int("BROWSER_MAX_PER_USER", 64)
        self.per_user_divisor = max(1, _to_int("BROWSER_PER_USER_DIVISOR", 3))
        self.swap_emergency_bytes = _to_int("BROWSER_SWAP_EMERGENCY_BYTES", 64 * MB)
        self.emergency_min_allowed = max(0, _to_int("BROWSER_EMERGENCY_MIN_ALLOWED", 1))

        self._lock = threading.Lock()
        self._allowed_global = max(1, _to_int("BROWSER_INITIAL_ALLOWED", 12))
        self._target_global = self._allowed_global
        self._active_total = 0
        self._active_by_user: dict[str, int] = defaultdict(int)
        # Measured, not guessed: a two-session browser scan took system
        # available memory from 4,331MB to 2,981MB -- 1,350MB for two sessions,
        # about 675MB each (system-level, so Chrome's shared pages are already
        # accounted for; summing per-process RSS overstates it at ~2GB).
        #
        # The old 180MB default was 3.75x low, and it is what every cold start
        # and every restart plans with until the adaptive estimate catches up:
        # on a host with 8GB free it would admit roughly 19 browsers where about
        # 5 fit, and the machine finds out by swapping.
        self._estimated_ram_per_browser_mb = _to_float("BROWSER_EST_RAM_MB", 700.0)
        self._estimate_sample_min_slots = max(1, _to_int("BROWSER_EST_SAMPLE_MIN_SLOTS", 2))
        self._estimate_min_sample_mb = _to_float("BROWSER_EST_SAMPLE_MIN_MB", 80.0)
        # Samples outside this band are discarded as implausible. At 768MB the
        # ceiling sat *below* the measured cost of a real browser session, so a
        # correct observation was thrown away as an outlier and the estimate
        # could never converge on the truth -- the one case where a guard
        # against bad data guarantees bad data.
        self._estimate_max_sample_mb = _to_float("BROWSER_EST_SAMPLE_MAX_MB", 2048.0)
        self._emergency_brake = False
        self._cpu_pressure_ticks = 0
        self._last_cpu_pct = 0.0
        self._last_available_mb = 0.0

        # Lease tracking — detect and reclaim leaked slots.
        self._lease_max_secs = _to_float("BROWSER_LEASE_MAX_SECS", 600.0)  # 10 min
        self._active_leases: dict[str, BrowserLease] = {}  # lease_id → lease

        self._stop_event = threading.Event()
        self._controller_thread: Optional[threading.Thread] = None

        self._last_swap_in = 0
        self._last_swap_out = 0
        if psutil:
            try:
                swap = psutil.swap_memory()
                self._last_swap_in = int(getattr(swap, "sin", 0) or 0)
                self._last_swap_out = int(getattr(swap, "sout", 0) or 0)
            except Exception:
                pass

    def start(self) -> None:
        with self._lock:
            if self._controller_thread and self._controller_thread.is_alive():
                return
            self._stop_event.clear()
            self._controller_thread = threading.Thread(
                target=self._run_loop,
                name="browser-capacity-controller",
                daemon=True,
            )
            self._controller_thread.start()

    def stop(self) -> None:
        self._stop_event.set()

    def _run_loop(self) -> None:
        consecutive_errors = 0
        while not self._stop_event.is_set():
            try:
                self._tick()
                consecutive_errors = 0
            except Exception:
                consecutive_errors += 1
                # Log every error, but only at WARNING for the first few, then ERROR
                if consecutive_errors <= 3:
                    logger.warning("browser-capacity _tick() failed (%d consecutive)", consecutive_errors, exc_info=True)
                elif consecutive_errors % 10 == 0:
                    # Avoid log spam — log every 10th consecutive failure at ERROR
                    logger.error("browser-capacity _tick() failing repeatedly (%d consecutive)", consecutive_errors, exc_info=True)
            self._stop_event.wait(max(1.0, self.control_interval_secs))

    def _tick(self) -> None:
        # Reap expired leases regardless of psutil availability.
        self._reap_expired_leases()

        if not psutil:
            return

        vm = psutil.virtual_memory()
        available_mb = float(vm.available) / MB
        reserve_mb = self.reserve_ram_gb * 1024.0
        cpu_pct = float(psutil.cpu_percent(interval=None))
        cpu_target = 100.0 - self.cpu_headroom_pct

        memory_target = math.floor(
            max(0.0, available_mb - reserve_mb - self.safety_buffer_mb)
            / max(64.0, self._estimated_ram_per_browser_mb)
        )
        memory_target = max(1, memory_target)
        target = min(self.max_global, memory_target)

        if cpu_pct > cpu_target + 5:
            self._cpu_pressure_ticks += 1
            target = max(1, target - 2)
        elif cpu_pct > cpu_target:
            self._cpu_pressure_ticks += 1
            target = max(1, target - 1)
        else:
            self._cpu_pressure_ticks = max(0, self._cpu_pressure_ticks - 1)

        swap_delta = 0
        try:
            swap = psutil.swap_memory()
            swap_in = int(getattr(swap, "sin", 0) or 0)
            swap_out = int(getattr(swap, "sout", 0) or 0)
            swap_delta = max(0, (swap_in - self._last_swap_in)) + max(0, (swap_out - self._last_swap_out))
            self._last_swap_in = swap_in
            self._last_swap_out = swap_out
        except Exception:
            swap_delta = 0

        emergency = (available_mb < reserve_mb) or (swap_delta >= self.swap_emergency_bytes)
        if emergency:
            # A hard zero can deadlock the watchlist batch path and force a
            # much heavier per-item fallback storm. Keep a tiny floor so the
            # scheduler can still make forward progress under pressure.
            target = min(target, self.emergency_min_allowed)

        with self._lock:
            self._target_global = target
            self._emergency_brake = emergency
            self._last_cpu_pct = cpu_pct
            self._last_available_mb = available_mb
            if target < self._allowed_global:
                # scale down immediately on pressure
                self._allowed_global = target
            elif target > self._allowed_global:
                # scale up with hysteresis (+1/+2 per control interval)
                self._allowed_global += min(self.scale_up_step, target - self._allowed_global)

    def _reap_expired_leases(self) -> None:
        """Force-release leases that have been held longer than _lease_max_secs."""
        now = time.time()
        with self._lock:
            expired = [
                lease for lease in self._active_leases.values()
                if (now - lease.acquired_at) >= self._lease_max_secs
            ]
            for lease in expired:
                logger.warning(
                    "Reaping expired browser lease %s (user=%s, slots=%d, held %.0fs)",
                    lease.lease_id[:8], lease.user_id, lease.slots,
                    now - lease.acquired_at,
                )
                self._active_leases.pop(lease.lease_id, None)
                current = self._active_by_user.get(lease.user_id, 0)
                new_val = max(0, current - lease.slots)
                if new_val == 0:
                    self._active_by_user.pop(lease.user_id, None)
                else:
                    self._active_by_user[lease.user_id] = new_val
                self._active_total = max(0, self._active_total - lease.slots)

    def _per_user_limit_unlocked(self) -> int:
        dyn = max(1, self._allowed_global // self.per_user_divisor)
        return min(self.max_per_user_hard, max(1, dyn))

    def _timeout_message_unlocked(self, user_id: str, requested_slots: int) -> str:
        per_user_limit = self._per_user_limit_unlocked()
        available = max(0, self._allowed_global - self._active_total)
        user_active = self._active_by_user.get(user_id, 0)
        user_available = max(0, per_user_limit - user_active)
        return (
            "Timed out waiting for browser slots "
            f"(requested={requested_slots}, allowed={self._allowed_global}, "
            f"target={self._target_global}, active={self._active_total}, "
            f"available={available}, user_active={user_active}, "
            f"user_available={user_available}, per_user_limit={per_user_limit}, "
            f"emergency_brake={self._emergency_brake})"
        )

    async def acquire(
        self,
        user_id: str,
        requested_slots: int,
        timeout_secs: float = 120.0,
        allow_partial: bool = True,
    ) -> BrowserLease:
        requested_slots = max(1, int(requested_slots or 1))
        deadline = time.monotonic() + max(1.0, timeout_secs)
        while True:
            with self._lock:
                per_user_limit = self._per_user_limit_unlocked()
                available = max(0, self._allowed_global - self._active_total)
                user_available = max(0, per_user_limit - self._active_by_user[user_id])
                if allow_partial:
                    grant = min(requested_slots, available, user_available)
                else:
                    # Strict mode: require the full requested allocation and
                    # prioritize deterministic launch size over per-user slicing.
                    grant = requested_slots if available >= requested_slots else 0
                if grant >= 1:
                    self._active_total += grant
                    self._active_by_user[user_id] += grant
                    lease = BrowserLease(
                        lease_id=uuid.uuid4().hex,
                        user_id=user_id,
                        slots=grant,
                        acquired_at=time.time(),
                    )
                    self._active_leases[lease.lease_id] = lease
                    return lease
            if time.monotonic() >= deadline:
                with self._lock:
                    msg = self._timeout_message_unlocked(user_id, requested_slots)
                raise TimeoutError(msg)
            await asyncio.sleep(0.25)

    def acquire_blocking(
        self,
        user_id: str,
        requested_slots: int,
        timeout_secs: float = 120.0,
        allow_partial: bool = True,
    ) -> BrowserLease:
        requested_slots = max(1, int(requested_slots or 1))
        deadline = time.monotonic() + max(1.0, timeout_secs)
        while True:
            with self._lock:
                per_user_limit = self._per_user_limit_unlocked()
                available = max(0, self._allowed_global - self._active_total)
                user_available = max(0, per_user_limit - self._active_by_user[user_id])
                if allow_partial:
                    grant = min(requested_slots, available, user_available)
                else:
                    # Strict mode: require the full requested allocation and
                    # prioritize deterministic launch size over per-user slicing.
                    grant = requested_slots if available >= requested_slots else 0
                if grant >= 1:
                    self._active_total += grant
                    self._active_by_user[user_id] += grant
                    lease = BrowserLease(
                        lease_id=uuid.uuid4().hex,
                        user_id=user_id,
                        slots=grant,
                        acquired_at=time.time(),
                    )
                    self._active_leases[lease.lease_id] = lease
                    return lease
            if time.monotonic() >= deadline:
                with self._lock:
                    msg = self._timeout_message_unlocked(user_id, requested_slots)
                raise TimeoutError(msg)
            time.sleep(0.25)

    def release(self, lease: Optional[BrowserLease], observed_rss_bytes: int = 0) -> None:
        if not lease:
            return
        with self._lock:
            self._active_leases.pop(lease.lease_id, None)
            current = self._active_by_user.get(lease.user_id, 0)
            new_val = max(0, current - lease.slots)
            if new_val == 0:
                self._active_by_user.pop(lease.user_id, None)
            else:
                self._active_by_user[lease.user_id] = new_val
            self._active_total = max(0, self._active_total - lease.slots)

            if observed_rss_bytes and lease.slots >= self._estimate_sample_min_slots:
                sample_mb = (float(observed_rss_bytes) / MB) / float(lease.slots)
                # Learn from multi-browser runs only; 1-slot scans include too
                # much fixed Python/Chrome overhead and can wildly overstate the
                # marginal cost per additional browser.
                if self._estimate_min_sample_mb <= sample_mb <= self._estimate_max_sample_mb:
                    self._estimated_ram_per_browser_mb = (
                        self._estimated_ram_per_browser_mb * 0.85
                        + sample_mb * 0.15
                    )

    def get_limits(self) -> dict:
        with self._lock:
            return {
                "global_allowed": self._allowed_global,
                "global_target": self._target_global,
                "global_active": self._active_total,
                "global_available": max(0, self._allowed_global - self._active_total),
                "active_leases": len(self._active_leases),
                "per_user_limit": self._per_user_limit_unlocked(),
                "estimated_ram_per_browser_mb": round(self._estimated_ram_per_browser_mb, 2),
                "reserve_ram_gb": self.reserve_ram_gb,
                "cpu_headroom_pct": self.cpu_headroom_pct,
                "last_cpu_pct": round(self._last_cpu_pct, 2),
                "last_available_mb": round(self._last_available_mb, 2),
                "emergency_brake": self._emergency_brake,
            }
