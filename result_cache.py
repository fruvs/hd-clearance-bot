#!/usr/bin/env python3
"""
Cache finished /getdeals results until the next clearance drop.

Why a plain TTL is the wrong tool
---------------------------------
Clearance stock does not decay smoothly -- it is replaced in a drop, and the
drop is what makes yesterday's answer wrong. A fixed "cache for 8 hours" is
therefore right or catastrophically wrong depending only on where the drop
falls inside those 8 hours:

    scanned 22:00, cached 8h  ->  serves PRE-drop stock until 06:00, straight
                                  through the most valuable hours of the day
    scanned 01:00, cached 8h  ->  correct all morning

So the expiry is `min(now + max_ttl, next_drop_boundary)`. The cap keeps any
single answer from getting stale-by-age; the boundary makes it structurally
impossible to serve pre-drop stock after a drop. Both are needed: the cap alone
has the bug above, and the boundary alone would let a 00:30 scan be served for
23 hours.

Which midnight
--------------
Stores span US time zones and we do not have a reliable per-store zone, so the
boundary is computed in one configurable zone that defaults to the EASTERNMOST
one. That choice is deliberate and asymmetric:

    expiring early  -> a redundant rescan. Costs time, nothing else.
    expiring late   -> serving pre-drop stock as if it were current.

Anchoring to the easternmost zone means every store's cache expires at or
before its own local drop. A California store rescans up to three hours sooner
than it strictly had to, which is the cheap side of the trade.

What is cached
--------------
The enriched payload products.py produces -- the finished answer. Caching only
the scan would still leave the expensive enrichment pass (8 browsers, up to a
15 minute timeout) running on every request, which is most of the wait.
"""

import json
import logging
import os
import shutil
import time
from datetime import datetime, timedelta
from typing import Optional

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover - Python < 3.9 is not supported anyway
    ZoneInfo = None

logger = logging.getLogger(__name__)

# Drops land "about midnight". The margin holds the cache a little past the
# hour so the first scan of the day does not land mid-drop and capture a
# half-updated catalogue.
DEFAULT_BOUNDARY_HOUR = int(os.getenv("DEALS_CACHE_BOUNDARY_HOUR", "0"))
DEFAULT_BOUNDARY_MARGIN_MIN = int(os.getenv("DEALS_CACHE_BOUNDARY_MARGIN_MIN", "30"))
DEFAULT_MAX_TTL_SECS = int(os.getenv("DEALS_CACHE_MAX_TTL_SECS", str(8 * 3600)))
DEFAULT_TZ = os.getenv("DEALS_CACHE_TZ", "America/New_York")
DEFAULT_ENABLED = os.getenv("DEALS_CACHE_ENABLED", "1").strip().lower() in {"1", "true", "yes", "on"}


def _zone(tz_name: str):
    if ZoneInfo is None:
        return None
    try:
        return ZoneInfo(tz_name)
    except Exception:
        logger.warning("result_cache: unknown timezone %r; falling back to local time", tz_name)
        return None


def next_drop_boundary(
    now: Optional[datetime] = None,
    *,
    hour: int = DEFAULT_BOUNDARY_HOUR,
    margin_minutes: int = DEFAULT_BOUNDARY_MARGIN_MIN,
    tz_name: str = DEFAULT_TZ,
) -> datetime:
    """
    The next moment after `now` at which cached stock stops being trustworthy.

    Returned in `now`'s own timezone so callers can subtract without thinking
    about zones.
    """
    tz = _zone(tz_name)
    if now is None:
        now = datetime.now(tz) if tz else datetime.now()
    local = now.astimezone(tz) if (tz and now.tzinfo) else now

    boundary = local.replace(hour=hour, minute=0, second=0, microsecond=0) + timedelta(
        minutes=margin_minutes
    )
    if boundary <= local:
        boundary += timedelta(days=1)
    return boundary.astimezone(now.tzinfo) if now.tzinfo else boundary


def ttl_seconds(
    now: Optional[datetime] = None,
    *,
    max_ttl_secs: int = DEFAULT_MAX_TTL_SECS,
    hour: int = DEFAULT_BOUNDARY_HOUR,
    margin_minutes: int = DEFAULT_BOUNDARY_MARGIN_MIN,
    tz_name: str = DEFAULT_TZ,
) -> float:
    """How long an answer produced at `now` may be served for."""
    tz = _zone(tz_name)
    if now is None:
        now = datetime.now(tz) if tz else datetime.now()
    boundary = next_drop_boundary(
        now, hour=hour, margin_minutes=margin_minutes, tz_name=tz_name
    )
    until_boundary = (boundary - now).total_seconds()
    # Never negative: a boundary in the past would mean serving stale stock.
    return max(0.0, min(float(max_ttl_secs), until_boundary))


class DealsCache:
    """
    A disk-backed store of finished per-store results.

    On disk rather than in memory because the useful lifetime here is hours,
    not the seconds the in-process scan cache deals with. An in-memory cache
    with an 8 hour TTL quietly becomes a 0 second cache every time the bot
    restarts -- and every user who arrives after a deploy pays for a cold scan
    simultaneously, which is precisely the load spike caching exists to remove.
    """

    def __init__(
        self,
        cache_dir: str,
        *,
        max_ttl_secs: int = DEFAULT_MAX_TTL_SECS,
        boundary_hour: int = DEFAULT_BOUNDARY_HOUR,
        boundary_margin_min: int = DEFAULT_BOUNDARY_MARGIN_MIN,
        tz_name: str = DEFAULT_TZ,
        enabled: bool = DEFAULT_ENABLED,
    ) -> None:
        self.cache_dir = cache_dir
        self.max_ttl_secs = max_ttl_secs
        self.boundary_hour = boundary_hour
        self.boundary_margin_min = boundary_margin_min
        self.tz_name = tz_name
        self.enabled = enabled
        if self.enabled:
            os.makedirs(self.cache_dir, exist_ok=True)

    # -- paths ---------------------------------------------------------
    def _payload_path(self, store_id: str) -> str:
        return os.path.join(self.cache_dir, f"store_{store_id}.json")

    def _meta_path(self, store_id: str) -> str:
        return os.path.join(self.cache_dir, f"store_{store_id}.meta.json")

    # -- reads ---------------------------------------------------------
    def get(self, store_id: str) -> Optional[str]:
        """Path to a still-valid cached payload, or None."""
        if not self.enabled:
            return None
        payload, meta = self._payload_path(store_id), self._meta_path(store_id)
        if not (os.path.exists(payload) and os.path.exists(meta)):
            return None
        try:
            with open(meta) as fh:
                info = json.load(fh)
            expires_at = float(info["expires_at"])
        except (OSError, ValueError, KeyError, TypeError):
            # Unreadable metadata means we cannot prove the entry is fresh, and
            # an entry we cannot prove is fresh must not be served.
            self.invalidate(store_id)
            return None

        if time.time() >= expires_at:
            self.invalidate(store_id)
            return None
        return payload

    def age_and_expiry(self, store_id: str):
        """(age_secs, secs_until_expiry) for a live entry, else None."""
        meta = self._meta_path(store_id)
        if not os.path.exists(meta):
            return None
        try:
            with open(meta) as fh:
                info = json.load(fh)
            now = time.time()
            return now - float(info["created_at"]), float(info["expires_at"]) - now
        except (OSError, ValueError, KeyError, TypeError):
            return None

    # -- writes --------------------------------------------------------
    def put(self, store_id: str, src_path: str) -> bool:
        """Copy a finished result into the cache. Returns whether it was stored."""
        if not self.enabled:
            return False
        if not os.path.exists(src_path):
            return False
        if not self._is_worth_caching(src_path):
            return False

        ttl = ttl_seconds(
            max_ttl_secs=self.max_ttl_secs,
            hour=self.boundary_hour,
            margin_minutes=self.boundary_margin_min,
            tz_name=self.tz_name,
        )
        if ttl <= 0:
            return False

        now = time.time()
        payload, meta = self._payload_path(store_id), self._meta_path(store_id)
        tmp_payload, tmp_meta = payload + ".tmp", meta + ".tmp"
        try:
            shutil.copyfile(src_path, tmp_payload)
            with open(tmp_meta, "w") as fh:
                json.dump(
                    {
                        "store_id": store_id,
                        "created_at": now,
                        "expires_at": now + ttl,
                        "ttl_secs": ttl,
                        "source": os.path.basename(src_path),
                    },
                    fh,
                )
            # Payload first: a reader that sees metadata must find the payload
            # already in place, never the other way round.
            os.replace(tmp_payload, payload)
            os.replace(tmp_meta, meta)
        except OSError as exc:
            logger.warning("result_cache: could not cache store %s: %s", store_id, exc)
            for p in (tmp_payload, tmp_meta):
                try:
                    os.remove(p)
                except OSError:
                    pass
            return False

        logger.info(
            "result_cache: stored store=%s for %.1fh (until %s)",
            store_id, ttl / 3600.0,
            datetime.fromtimestamp(now + ttl).strftime("%Y-%m-%d %H:%M"),
        )
        return True

    @staticmethod
    def _is_worth_caching(src_path: str) -> bool:
        """
        Refuse to cache an empty result.

        An empty payload is far more likely to be a failure than the truth: a
        surveyed store carries hundreds of clearance items (measured: 234-311
        productive categories per store, ~1,000+ items). Enrichment, meanwhile,
        used to answer a wholesale block by writing "[]" and exiting 0 -- 482
        Access Denied responses producing a 2-byte result from a scan that had
        found 985 signals.

        Caching that would turn one refused request into hours of confidently
        served emptiness, which is strictly worse than not caching at all. The
        rare store that genuinely has nothing simply gets rescanned.
        """
        try:
            with open(src_path) as fh:
                payload = json.load(fh)
        except (OSError, ValueError):
            return False
        if isinstance(payload, (list, dict)) and len(payload) == 0:
            logger.warning(
                "result_cache: refusing to cache an empty result (%s)",
                os.path.basename(src_path),
            )
            return False
        return True

    def invalidate(self, store_id: str) -> None:
        for p in (self._payload_path(store_id), self._meta_path(store_id)):
            try:
                os.remove(p)
            except OSError:
                pass

    def purge_expired(self) -> int:
        """Drop entries that have aged out. Returns how many were removed."""
        if not self.enabled or not os.path.isdir(self.cache_dir):
            return 0
        removed = 0
        now = time.time()
        for name in os.listdir(self.cache_dir):
            if not name.endswith(".meta.json"):
                continue
            store_id = name[len("store_"):-len(".meta.json")]
            try:
                with open(os.path.join(self.cache_dir, name)) as fh:
                    expires_at = float(json.load(fh)["expires_at"])
            except (OSError, ValueError, KeyError, TypeError):
                self.invalidate(store_id)
                removed += 1
                continue
            if now >= expires_at:
                self.invalidate(store_id)
                removed += 1
        return removed
