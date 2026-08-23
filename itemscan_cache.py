#!/usr/bin/env python3
"""
Cache item lookups by state, so a scan nobody needs twice runs once.

State and nationwide lookups are the expensive ones -- a scan-all touches every
store in the file -- and two users asking about the same item on the same day
are asking a question that has one answer. A single-store lookup is deliberately
NOT cached: it is the cheapest scan there is, and it is the one people run when
they are standing in the aisle wanting the current number.

Keyed per state rather than per request shape
---------------------------------------------
A nationwide scan is the union of the states, so storing it that way makes the
useful case fall out for free: if someone scanned TX this morning, a scan-all
this afternoon can skip Texas and fold the stored rows into its results. Keying
on the request shape instead ("all" as one blob) would make that impossible --
the same work would be paid for twice because it arrived under a different name.

Freshness follows the same clearance drop boundary as everything else: a price
from before the drop is not a stale answer, it is a wrong one.
"""

import json
import logging
import os
import time
from typing import Dict, Iterable, List, Optional

import result_cache

logger = logging.getLogger(__name__)

ENABLED = os.getenv("ITEMSCAN_CACHE_ENABLED", "1").strip().lower() in {"1", "true", "yes", "on"}

# Same ceiling as the deals cache, and the same drop boundary underneath it.
MAX_TTL_SECS = int(os.getenv("ITEMSCAN_CACHE_MAX_TTL_SECS", str(8 * 3600)))


def _safe(part: str) -> str:
    return "".join(c for c in str(part) if c.isalnum() or c in "-_").lower()[:40]


class ItemScanCache:
    def __init__(self, cache_dir: str, *, enabled: bool = ENABLED) -> None:
        self.cache_dir = cache_dir
        self.enabled = enabled
        if self.enabled:
            os.makedirs(self.cache_dir, exist_ok=True)

    def _path(self, item_id: str, state: str) -> str:
        return os.path.join(self.cache_dir, f"item_{_safe(item_id)}__{_safe(state)}.json")

    # -- reads ---------------------------------------------------------
    def get_state(self, item_id: str, state: str) -> Optional[List[dict]]:
        """Rows for one state, if they are still good for this clearance cycle."""
        if not self.enabled:
            return None
        path = self._path(item_id, state)
        if not os.path.exists(path):
            return None
        try:
            with open(path) as fh:
                rec = json.load(fh)
            if time.time() >= float(rec["expires_at"]):
                self.invalidate(item_id, state)
                return None
            rows = rec.get("rows")
            return rows if isinstance(rows, list) else None
        except (OSError, ValueError, KeyError, TypeError):
            # Unreadable means unprovable; an answer we cannot date is not served.
            self.invalidate(item_id, state)
            return None

    def cached_states(self, item_id: str, states: Iterable[str]) -> Dict[str, List[dict]]:
        """Whichever of `states` are already answered for this item."""
        out: Dict[str, List[dict]] = {}
        for st in states:
            rows = self.get_state(item_id, st)
            if rows is not None:
                out[str(st).upper()] = rows
        return out

    # -- writes --------------------------------------------------------
    def put_state(self, item_id: str, state: str, rows: List[dict]) -> bool:
        """
        Store one state's rows.

        An empty list is stored on purpose here, unlike the deals cache: "this
        item is not on clearance anywhere in Vermont" is a real answer to a real
        question, and re-deriving it means scanning every store in the state.
        """
        if not self.enabled:
            return False
        ttl = result_cache.ttl_seconds(max_ttl_secs=MAX_TTL_SECS)
        if ttl <= 0:
            return False
        now = time.time()
        path = self._path(item_id, state)
        tmp = path + ".tmp"
        try:
            with open(tmp, "w") as fh:
                json.dump({
                    "item_id": str(item_id),
                    "state": str(state).upper(),
                    "created_at": now,
                    "expires_at": now + ttl,
                    "rows": rows,
                }, fh)
            os.replace(tmp, path)
        except OSError as exc:
            logger.warning("itemscan_cache: could not store %s/%s: %s", item_id, state, exc)
            return False
        return True

    def put_rows_by_state(self, item_id: str, rows: List[dict],
                          store_state: Dict[str, str],
                          states_covered: Iterable[str]) -> int:
        """
        Split a scan's rows across the states it actually covered.

        `states_covered` matters: a state with no matching rows still got
        scanned, and recording it as covered is what stops the next scan-all
        from paying for it again.
        """
        grouped: Dict[str, List[dict]] = {str(s).upper(): [] for s in states_covered}
        for row in rows or ():
            st = store_state.get(str(row.get("storeId")))
            if st and st.upper() in grouped:
                grouped[st.upper()].append(row)
        stored = 0
        for st, group in grouped.items():
            if self.put_state(item_id, st, group):
                stored += 1
        return stored

    def invalidate(self, item_id: str, state: str) -> None:
        try:
            os.remove(self._path(item_id, state))
        except OSError:
            pass

    def purge_expired(self) -> int:
        if not self.enabled or not os.path.isdir(self.cache_dir):
            return 0
        removed, now = 0, time.time()
        for name in os.listdir(self.cache_dir):
            if not name.startswith("item_") or not name.endswith(".json"):
                continue
            path = os.path.join(self.cache_dir, name)
            try:
                with open(path) as fh:
                    if now < float(json.load(fh)["expires_at"]):
                        continue
            except (OSError, ValueError, KeyError, TypeError):
                pass
            try:
                os.remove(path)
                removed += 1
            except OSError:
                pass
        return removed


def store_state_map(stores_by_state: dict) -> Dict[str, str]:
    """{storeId: STATE} so a scan's rows can be filed by state."""
    out: Dict[str, str] = {}
    for state, stores in (stores_by_state or {}).items():
        for store in stores or ():
            sid = str(store.get("storeId") or "").strip()
            if sid:
                out[sid] = str(state).upper()
    return out


def pairs_excluding(stores_by_state: dict, skip_states: Iterable[str]) -> List[dict]:
    """
    Store/zip pairs for everywhere except the states already answered.

    Handed to the scanner as --pairs-file, which is what turns "we already know
    Texas" into work not done rather than work repeated.
    """
    skip = {str(s).upper() for s in skip_states}
    pairs = []
    for state, stores in (stores_by_state or {}).items():
        if str(state).upper() in skip:
            continue
        for store in stores or ():
            sid = str(store.get("storeId") or "").strip()
            zip_code = str(store.get("zipCode") or "").strip()
            if sid:
                pairs.append({"storeId": sid, "zipCode": zip_code})
    return pairs


def all_states(stores_by_state: dict) -> List[str]:
    return sorted({str(s).upper() for s in (stores_by_state or {})})
