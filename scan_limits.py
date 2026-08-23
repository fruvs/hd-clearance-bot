"""Per-user rate limits for the commands that start a scan.

The scan scheduler already caps how many jobs one user can have *in flight*
(SCAN_MAX_JOBS_PER_USER, 4). That is a concurrency guard, not a rate limit:
four at a time, forever, is still unlimited. Nothing stopped a user from
holding the queue open indefinitely, and since the plain API is mostly being
refused right now, most scans fall back to a browser session that measured
~675MB against a 5G container.

Three rules per action, because they fail differently:

  cooldown  stops the double-click and the held-down button
  per hour  stops a session of grinding
  per day   stops the slow grind that stays under the hourly bar

A rejected attempt is not recorded. Being rate limited should not extend the
window it is measured over -- otherwise someone who keeps clicking can never
get back in, which punishes impatience rather than volume.

Events live in SQLite so the limits survive a restart. The bot is redeployed
often enough that an in-memory ledger would be close to no limit at all.
"""

from __future__ import annotations

import math
import os
import time
from dataclasses import dataclass

HOUR = 3600
DAY = 86400


def _seconds_until(remaining: float) -> int:
    """Whole seconds to wait, rounded up and never below one.

    Rounding to nearest would hand back 0 for a 0.4s remainder, which reads as
    "try again in 0s" and, worse, invites a retry the window will still refuse.
    """
    return max(1, math.ceil(remaining))


def _env_int(name: str, default: int) -> int:
    try:
        return max(0, int(os.getenv(name, str(default))))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class ActionLimits:
    """What one kind of scan is allowed to do."""

    cooldown_secs: int
    per_hour: int
    per_day: int

    def describe(self) -> str:
        return f"{self.per_hour}/hour, {self.per_day}/day, {self.cooldown_secs}s apart"


@dataclass(frozen=True)
class RateLimited:
    """Why an attempt was refused, and when to come back."""

    rule: str          # "cooldown" | "hourly" | "daily"
    retry_after: int   # whole seconds
    limit: int

    @property
    def message(self) -> str:
        wait = _human_delay(self.retry_after)
        if self.rule == "cooldown":
            return (
                f"⏳ Slow down a moment — scans are limited to one every "
                f"{self.limit}s. Try again in {wait}."
            )
        if self.rule == "hourly":
            return (
                f"⏳ You have used all {self.limit} scans for this hour. "
                f"Your next one is available in {wait}."
            )
        return (
            f"⏳ You have used all {self.limit} scans for today. "
            f"Your next one is available in {wait}."
        )


def _human_delay(seconds: int) -> str:
    seconds = max(1, int(seconds))
    if seconds < 60:
        return f"{seconds}s"
    minutes, secs = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m" if not secs else f"{minutes}m {secs}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h" if not minutes else f"{hours}h {minutes}m"


# Defaults are sized against what a scan actually costs. A check-stock run
# covers eight stores and takes roughly a minute when it has to fall back to
# the browser, so twenty an hour is more than a person browsing the deals feed
# will reach, and the daily cap only bites on sustained grinding.
DEFAULT_LIMITS: dict[str, ActionLimits] = {
    "checkstock": ActionLimits(
        cooldown_secs=_env_int("SCAN_LIMIT_CHECKSTOCK_COOLDOWN", 10),
        per_hour=_env_int("SCAN_LIMIT_CHECKSTOCK_PER_HOUR", 20),
        per_day=_env_int("SCAN_LIMIT_CHECKSTOCK_PER_DAY", 80),
    ),
    # Adding a watch scans every nearby store and then keeps costing money on
    # the monitor loop, so it is held a little tighter than a one-off lookup.
    "watch": ActionLimits(
        cooldown_secs=_env_int("SCAN_LIMIT_WATCH_COOLDOWN", 15),
        per_hour=_env_int("SCAN_LIMIT_WATCH_PER_HOUR", 15),
        per_day=_env_int("SCAN_LIMIT_WATCH_PER_DAY", 50),
    ),
}


class ScanRateLimiter:
    """Sliding-window limiter over a SQLite event log."""

    def __init__(self, connect, limits: dict[str, ActionLimits] | None = None):
        # connect() returns a sqlite3.Connection the caller owns closing.
        self._connect = connect
        self._limits = dict(limits or DEFAULT_LIMITS)
        self._ensure_schema()

    def _ensure_schema(self) -> None:
        conn = self._connect()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS scan_rate_events (
                    user_id TEXT NOT NULL,
                    action  TEXT NOT NULL,
                    ts      REAL NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_scan_rate_events_lookup
                ON scan_rate_events (user_id, action, ts)
                """
            )
            conn.commit()
        finally:
            conn.close()

    def limits_for(self, action: str) -> ActionLimits:
        return self._limits.get(action, DEFAULT_LIMITS["checkstock"])

    def check(self, user_id: str, action: str, *, now: float | None = None) -> RateLimited | None:
        """Would this attempt be allowed? Records nothing."""
        now = time.time() if now is None else now
        limits = self.limits_for(action)
        conn = self._connect()
        try:
            recent = [
                float(row[0])
                for row in conn.execute(
                    "SELECT ts FROM scan_rate_events "
                    "WHERE user_id = ? AND action = ? AND ts > ? ORDER BY ts",
                    (str(user_id), action, now - DAY),
                )
            ]
        finally:
            conn.close()
        return self._verdict(recent, limits, now)

    @staticmethod
    def _verdict(recent: list[float], limits: ActionLimits, now: float) -> RateLimited | None:
        if not recent:
            return None

        last = recent[-1]
        if limits.cooldown_secs and (now - last) < limits.cooldown_secs:
            return RateLimited(
                rule="cooldown",
                retry_after=_seconds_until(limits.cooldown_secs - (now - last)),
                limit=limits.cooldown_secs,
            )

        in_hour = [t for t in recent if t > now - HOUR]
        if limits.per_hour and len(in_hour) >= limits.per_hour:
            # Free again once the oldest event in the window ages out.
            oldest = in_hour[-limits.per_hour]
            return RateLimited(
                rule="hourly",
                retry_after=_seconds_until(oldest + HOUR - now),
                limit=limits.per_hour,
            )

        if limits.per_day and len(recent) >= limits.per_day:
            oldest = recent[-limits.per_day]
            return RateLimited(
                rule="daily",
                retry_after=_seconds_until(oldest + DAY - now),
                limit=limits.per_day,
            )
        return None

    def record(self, user_id: str, action: str, *, now: float | None = None) -> None:
        now = time.time() if now is None else now
        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO scan_rate_events (user_id, action, ts) VALUES (?, ?, ?)",
                (str(user_id), action, float(now)),
            )
            # Keep the table from growing without bound. Nothing older than a
            # day can affect any verdict.
            conn.execute("DELETE FROM scan_rate_events WHERE ts < ?", (now - DAY,))
            conn.commit()
        finally:
            conn.close()

    def claim(self, user_id: str, action: str, *, now: float | None = None) -> RateLimited | None:
        """Check and, if allowed, record. Returns None when the scan may run."""
        now = time.time() if now is None else now
        verdict = self.check(user_id, action, now=now)
        if verdict is None:
            self.record(user_id, action, now=now)
        return verdict

    def usage(self, user_id: str, action: str, *, now: float | None = None) -> tuple[int, int]:
        """(used this hour, used today) -- for /limits."""
        now = time.time() if now is None else now
        conn = self._connect()
        try:
            rows = [
                float(r[0])
                for r in conn.execute(
                    "SELECT ts FROM scan_rate_events "
                    "WHERE user_id = ? AND action = ? AND ts > ?",
                    (str(user_id), action, now - DAY),
                )
            ]
        finally:
            conn.close()
        return sum(1 for t in rows if t > now - HOUR), len(rows)
