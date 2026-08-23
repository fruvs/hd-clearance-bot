#!/usr/bin/env python3
"""
Remember which transport is actually working, so we stop paying to rediscover it.

Both /getdeals phases are API-first with a browser fallback. That order was
right when the API worked. Measured against the live gateway from a clean
address it currently does not, in a specific way:

    enrichment, API      -> answers ~167 items, then refuses the rest
    enrichment, browser  -> 0 refusals
    scan, API            -> refused outright (this is why browser mode exists)

So every request pays for a doomed API attempt before reaching the transport
that works. The abort makes that cheap (8 seconds, down from 327), but cheap is
not free, and it spends gateway goodwill on a question we already know the
answer to.

Hard-coding browser-first would be wrong in the other direction. The API is
substantially cheaper when it works -- no browser process, no ~4.4MB session
warmup, far less RAM per concurrent user -- and its blocks have been observed
to lift within hours. A permanent switch would quietly keep us on the expensive
transport long after the cheap one recovered.

So: a circuit breaker. Consecutive refusals open it and we go straight to the
browser; after a cooldown a single request is allowed through to see whether
the API is back. That is browser-first exactly while browser-first is true.
"""

import json
import logging
import os
import time
from typing import Dict

logger = logging.getLogger(__name__)

# Consecutive blocked runs before we stop trying the API for a phase. Two, not
# one, so a single unlucky run does not move everyone onto the costly path.
OPEN_AFTER_FAILURES = int(os.getenv("TRANSPORT_OPEN_AFTER_FAILURES", "2"))

# How long to skip the API before letting one request re-probe it. Blocks have
# been observed lifting in hours, so this trades a little waste for noticing.
COOLDOWN_SECS = float(os.getenv("TRANSPORT_COOLDOWN_SECS", str(30 * 60)))

ENABLED = os.getenv("TRANSPORT_HEALTH_ENABLED", "1").strip().lower() in {"1", "true", "yes", "on"}


class TransportHealth:
    """
    One breaker per phase ('scan', 'enrich').

    Persisted, because the knowledge is about the gateway rather than about this
    process: a restart should not send the next user back through a doomed API
    attempt that we already know fails.
    """

    def __init__(self, path: str, *, enabled: bool = ENABLED) -> None:
        self.path = path
        self.enabled = enabled
        self._state: Dict[str, dict] = self._load()

    # -- persistence ---------------------------------------------------
    def _load(self) -> Dict[str, dict]:
        try:
            with open(self.path) as fh:
                data = json.load(fh)
            return data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            return {}

    def _save(self) -> None:
        tmp = self.path + ".tmp"
        try:
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            with open(tmp, "w") as fh:
                json.dump(self._state, fh)
            os.replace(tmp, self.path)
        except OSError as exc:
            logger.debug("transport_health: could not persist state: %s", exc)

    # -- decisions -----------------------------------------------------
    def should_try_api(self, phase: str) -> bool:
        """False when the API is known-refused and still inside its cooldown."""
        if not self.enabled:
            return True
        entry = self._state.get(phase)
        if not entry or entry.get("failures", 0) < OPEN_AFTER_FAILURES:
            return True
        opened_at = float(entry.get("opened_at") or 0)
        if (time.time() - opened_at) >= COOLDOWN_SECS:
            # Half-open: let one request through to find out whether it is back.
            return True
        return False

    def record(self, phase: str, *, blocked: bool) -> None:
        entry = self._state.setdefault(phase, {"failures": 0, "opened_at": 0})
        if blocked:
            entry["failures"] = int(entry.get("failures", 0)) + 1
            if entry["failures"] >= OPEN_AFTER_FAILURES:
                entry["opened_at"] = time.time()
                logger.info(
                    "transport_health: %s API marked unhealthy after %d blocked run(s); "
                    "using the browser for the next %.0f minutes",
                    phase, entry["failures"], COOLDOWN_SECS / 60.0,
                )
        else:
            # One clean run is enough: the failure mode is the gateway refusing
            # us wholesale, not flakiness, so a success means it is answering.
            if entry.get("failures"):
                logger.info("transport_health: %s API is answering again", phase)
            entry["failures"] = 0
            entry["opened_at"] = 0
        self._save()

    def status(self, phase: str) -> str:
        entry = self._state.get(phase) or {}
        if entry.get("failures", 0) < OPEN_AFTER_FAILURES:
            return "healthy"
        remaining = COOLDOWN_SECS - (time.time() - float(entry.get("opened_at") or 0))
        return "unhealthy" if remaining > 0 else "probing"
