#!/usr/bin/env python3
# Ultra-fast clearance scanner (async, resilient proxy pool)
#
# (progress bar added; per-item terminal spam already gated by LOG_SIGNALS)
# What changed vs. the proxy-206 version:
# - Use the mobile-friendly `apionline.homedepot.com` GraphQL gateway + app-style headers
# - Keep curl (--http2) + async concurrency + proxy pool + paging fanout
# - Avoid dependency on IP-bound Akamai/PerimeterX cookies when possible
# - Clamp paging to the API's startIndex limit (0..720)
#
# Example:
#   python3 stockcheck.py --store-id 1254 --user-id 12345 \
#       --store-ids 1254,1232,6174 --allow-direct --debug

import os
import time
import argparse
import logging
import asyncio
import itertools
import threading
import re
import shutil
import random
import subprocess
import json
import sys
import uuid
import fcntl
import contextlib
from typing import List, Dict, Tuple, Optional
from urllib.parse import urlsplit, quote

import orjson
import httpx
from curl_cffi import requests as curl_cffi_requests
from tenacity import retry, wait_exponential, wait_random, stop_after_attempt

from hd_headers import build_desktop_headers, HD_API_BASE, DEFAULT_DESKTOP_UA
import browser_identity

# ------------------------------------------------------------------------------
# ------------------------------ CONFIG & CONSTANTS ----------------------------
# ------------------------------------------------------------------------------
# Exit code meaning "every first-page request was rejected", as opposed to "this
# store has no clearance items". Callers need to tell those apart: the first is
# worth retrying through the browser path, the second is a real answer.
EXIT_ALL_BLOCKED = 3
SCAN_ALL_FIRST_PAGES_FAILED = False

# Statuses that mean the gateway rejected us rather than answered us.
BLOCKED_STATUSES = frozenset({206, 401, 403, 407, 429})

# Fraction of first-page attempts that must be rejections before we call the run
# blocked, and the minimum sample before that fraction means anything.
BLOCK_ABORT_RATIO = float(os.getenv("BLOCK_ABORT_RATIO", "0.6"))
BLOCK_ABORT_MIN_SAMPLE = int(os.getenv("BLOCK_ABORT_MIN_SAMPLE", "60"))

# Fraction of the requested categories that must actually have been ANSWERED
# before a run counts as a scan of them rather than a sample of them. Answered,
# not attempted: a rejected request is an attempt too, and counting it as
# coverage is how a run that was refused 47% of the catalogue reported
# "coverage 800/800 (100%)" and exited 0.
BLOCK_MIN_COVERAGE = float(os.getenv("BLOCK_MIN_COVERAGE", "0.95"))


# Deep pages are where the clearance actually is. Measured against the live
# gateway across 12 multi-page categories at one store, page 1 contained
# clearance in ZERO of them -- Home Depot sorts clearance to the back of a
# category. A quietly dropped deep page is therefore not a rounding error, it
# is the deals themselves, and the scan that dropped it still reports success.
DEEP_PAGE_MIN_COVERAGE = float(os.getenv("DEEP_PAGE_MIN_COVERAGE", "0.90"))
DEEP_PAGE_ATTEMPTS = max(1, int(os.getenv("DEEP_PAGE_ATTEMPTS", "2")))


class DeepPageTracker:
    """Counts the pagination requests a run asked for against the ones it got."""

    def __init__(self) -> None:
        self.requested = 0
        self.answered = 0

    def add_requested(self, n: int) -> None:
        self.requested += n

    def add_answered(self, n: int) -> None:
        self.answered += n

    @property
    def missing(self) -> int:
        return max(0, self.requested - self.answered)

    @property
    def coverage(self) -> float:
        return (self.answered / self.requested) if self.requested else 1.0


class BrowserBlockedError(RuntimeError):
    """Raised when the browser session is being rejected wholesale."""


class BrowserBlockTracker:
    """
    Watch the browser path for wholesale rejection.

    The browser worker used to `continue` past any failed page with a
    debug-level log line, so a run that was 403ed on every request finished
    "successfully" with zero products -- indistinguishable from a store that
    genuinely has no clearance. That is how a blocked survey silently becomes
    data claiming those categories are empty.

    Detection has to be live rather than post-hoc: there is no value in grinding
    through 8,615 rejected requests to conclude at the end that we were blocked.
    """

    def __init__(self) -> None:
        self.ok = 0
        self.blocked = 0
        self.other_failed = 0
        self._warned = False

    @property
    def attempted(self) -> int:
        return self.ok + self.blocked + self.other_failed

    @property
    def block_ratio(self) -> float:
        return (self.blocked / self.attempted) if self.attempted else 0.0

    def record(self, ok: bool, status) -> None:
        if ok:
            self.ok += 1
            return
        try:
            code = int(status)
        except (TypeError, ValueError):
            code = 0
        if code in BLOCKED_STATUSES:
            self.blocked += 1
        else:
            self.other_failed += 1

    def should_abort(self) -> bool:
        return (
            self.attempted >= BLOCK_ABORT_MIN_SAMPLE
            and self.block_ratio >= BLOCK_ABORT_RATIO
        )

    def record_batch(self, results) -> None:
        """Record a whole batch of browser results, ignoring malformed entries."""
        for r in results or ():
            if isinstance(r, dict):
                self.record(bool(r.get("ok")), r.get("status"))

    def check_abort(self) -> None:
        """Stop the run once the session is clearly being rejected wholesale."""
        if not self.should_abort():
            return
        self.warn_once()
        raise BrowserBlockedError(
            f"{self.blocked}/{self.attempted} first-page requests rejected "
            f"({100 * self.block_ratio:.0f}%)"
        )

    def warn_once(self) -> None:
        if self._warned:
            return
        self._warned = True
        logger.error(
            "[browser] Gateway is rejecting this session: %d of %d first-page requests "
            "returned %s (%.0f%%). Aborting rather than reporting the remaining "
            "categories as empty.",
            self.blocked, self.attempted,
            "/".join(str(s) for s in sorted(BLOCKED_STATUSES)),
            100 * self.block_ratio,
        )

def _raise_if_blocked(tracker: "BrowserBlockTracker", nav_params, label: str) -> None:
    """
    Decide, once a browser run is over, whether it is an answer or a rejection.

    Blocked beats every other diagnosis: it explains both "all workers failed"
    and "zero products", and it is the one that must never reach the user as
    "no clearance items found".

    A run that never got a single request out says nothing either way -- that is
    a startup failure, which the callers already diagnose and recover from.
    """
    if not tracker.attempted:
        return

    coverage = tracker.ok / len(nav_params) if nav_params else 1.0
    logger.info(
        "[%s] First-page outcomes: ok=%d blocked=%d other_failed=%d "
        "(%.0f%% blocked), answered %d/%d categories (%.0f%%)",
        label, tracker.ok, tracker.blocked, tracker.other_failed,
        100 * tracker.block_ratio,
        tracker.ok, len(nav_params), 100 * coverage,
    )

    global SCAN_ALL_FIRST_PAGES_FAILED

    if tracker.should_abort() or (tracker.blocked and not tracker.ok):
        tracker.warn_once()
        SCAN_ALL_FIRST_PAGES_FAILED = True
        raise BrowserBlockedError(
            f"gateway rejected {tracker.blocked}/{tracker.attempted} first-page requests"
        )

    # Two ways to end up without an answer for a category: a worker bailed out
    # before reaching it, or the gateway refused it. Neither is emptiness. A run
    # that was refused half the catalogue still returns real products for the
    # other half -- and reporting that as a complete scan understates the store
    # by exactly the amount that was blocked, silently.
    if coverage < BLOCK_MIN_COVERAGE:
        SCAN_ALL_FIRST_PAGES_FAILED = True
        logger.error(
            "[%s] Incomplete scan: only %d of %d categories were answered (%.0f%%) "
            "-- %d rejected, %d never reached. This run says nothing about those.",
            label, tracker.ok, len(nav_params), 100 * coverage,
            tracker.blocked, len(nav_params) - tracker.attempted,
        )
        raise BrowserBlockedError(
            f"incomplete coverage: {tracker.ok}/{len(nav_params)} categories answered"
        )


def _raise_if_pages_lost(tracker: "DeepPageTracker", label: str) -> None:
    """
    Decide whether the pagination pass actually covered what it asked for.

    Separate from the first-page verdict because the two failures mean
    different things: losing first pages means we never learned a category
    exists, while losing deep pages means we found the category and then
    dropped the part of it that holds the clearance. Both end up reported to
    the user as "fewer deals than there are", with nothing in the logs.
    """
    if not tracker.requested:
        return

    logger.info(
        "[%s] Deep pages: %d/%d answered (%.0f%%)",
        label, tracker.answered, tracker.requested, 100 * tracker.coverage,
    )
    if tracker.coverage < DEEP_PAGE_MIN_COVERAGE:
        logger.error(
            "[%s] Incomplete pagination: %d of %d deep page(s) never answered (%.0f%% covered). "
            "Clearance sits on these pages, so this run under-reports the store.",
            label, tracker.missing, tracker.requested, 100 * tracker.coverage,
        )
        raise BrowserBlockedError(
            f"incomplete pagination: {tracker.answered}/{tracker.requested} deep pages answered"
        )


# Absolute defaults. Both were CWD-relative, so a standalone run from anywhere
# but the repo root read no nav params and scattered error logs into whatever
# directory it happened to start in. bot.py always passes --navparams
# explicitly, which is what kept this from being noticed.
_SC_BASE_DIR      = os.path.dirname(os.path.abspath(__file__))
NAVPARAMS_FILE    = os.path.join(_SC_BASE_DIR, "nav_params.txt")
ERROR_LOG_FILE    = os.path.join(_SC_BASE_DIR, "xerror_log.jsonl")  # jsonl not json
IN_STOCK_SUFFIX   = "Z1z175a5"

# Home Depot enforces 24. We clamp to 24 regardless of CLI/env.
PAGE_SIZE         = 24
MAX_START_INDEX   = 720  # API limit: startIndex must be 0..720 (inclusive)

# Global async concurrency gate across all proxies/clients.
ASYNC_CONCURRENCY = int(os.getenv("ASYNC_CONCURRENCY", "35"))

# Batch flush thresholds for file writes.
# (Hard-coded to avoid huge in-memory buffers and to keep output files updating frequently.)
RESULTS_BATCH_SIZE   = 250
SIGNALS_BATCH_SIZE   = 20
# Also flush results periodically even if the batch size hasn't been hit.
RESULTS_FLUSH_INTERVAL_SECS = 5.0
PROGRESS_RENDER_EVERY = max(1, int(os.getenv("STOCKCHECK_PROGRESS_EVERY", "100")))

# curl timeouts/retries (Python TLS tends to get blocked; curl --http2 works reliably)
CURL_TIMEOUT_SECS = float(os.getenv("CURL_TIMEOUT_SECS", "20.0"))  # legacy default
CURL_CONNECT_TIMEOUT_SECS = float(os.getenv("CURL_CONNECT_TIMEOUT_SECS", "4.0"))
CURL_TIMEOUT_SECS_DIRECT = float(os.getenv("CURL_TIMEOUT_SECS_DIRECT", str(CURL_TIMEOUT_SECS)))
CURL_TIMEOUT_SECS_PROXY = float(os.getenv("CURL_TIMEOUT_SECS_PROXY", str(min(CURL_TIMEOUT_SECS, 12.0))))
CURL_HTTP1        = os.getenv("CURL_HTTP1", "0") == "1"
CURL_HTTP1_PROXY  = os.getenv("CURL_HTTP1_PROXY", "0") == "1"
MAX_RETRIES       = int(os.getenv("MAX_RETRIES", "3"))

# De-dup results across ALL nav params? (0/1)
DEDUP_RESULTS     = os.getenv("DEDUP_RESULTS", "0") == "1"

# Proxy behavior
MAX_PROXIES             = int(os.getenv("MAX_PROXIES", "300"))
PROXY_COOLDOWN_SECS     = int(os.getenv("PROXY_COOLDOWN_SECS", "60"))
# Optional direct fallback for standalone debugging. /getdeals passes --proxy-only.
ALLOW_DIRECT_FALLBACK   = os.getenv("ALLOW_DIRECT_FALLBACK", "0") == "1"
PROXY_VALIDATE          = os.getenv("PROXY_VALIDATE", "1") == "1"
PROXY_VALIDATE_LIMIT    = int(os.getenv("PROXY_VALIDATE_LIMIT", "120"))
PROXY_VALIDATE_CONCURRENCY = int(os.getenv("PROXY_VALIDATE_CONCURRENCY", "10"))
PROXY_DISABLE_LOG_LIMIT = max(0, int(os.getenv("PROXY_DISABLE_LOG_LIMIT", "50")))
# Prevent overloading a small proxy pool (common cause of sudden mass 206/403 blocks).
PER_ROUTE_CONCURRENCY   = max(1, int(os.getenv("PER_ROUTE_CONCURRENCY", "1")))
DIRECT_ROUTE_CONCURRENCY = max(1, int(os.getenv("DIRECT_ROUTE_CONCURRENCY", str(PER_ROUTE_CONCURRENCY))))

# Anti-bot pacing — defaults tuned for realistic browsing cadence without
# over-throttling.  Old defaults (900/2600) cut throughput ~3.5x for no gain.
# HD's Akamai WAF targets sub-100ms bursts, not 200-800ms intervals.
ENABLE_GLOBAL_JITTER = os.getenv("ENABLE_GLOBAL_JITTER", "1") == "1"
GLOBAL_REQUEST_JITTER_MS_MIN = int(os.getenv("GLOBAL_REQUEST_JITTER_MS_MIN", "200"))
GLOBAL_REQUEST_JITTER_MS_MAX = int(os.getenv("GLOBAL_REQUEST_JITTER_MS_MAX", "800"))

# 206 GenericError handling: cooldown first; only disable after N consecutive hits.

GENERICERROR_206_DISABLE_THRESHOLD = int(os.getenv("GENERICERROR_206_DISABLE_THRESHOLD", "6"))
GENERICERROR_206_COOLDOWN_SECS = int(os.getenv("GENERICERROR_206_COOLDOWN_SECS", "240"))

# Disabling used to be permanent for the lifetime of the scan, which is a bad
# fit for a cheap/flaky pool: a burst of blocks early in a long catalog scan
# retires routes that would have recovered, and once every route is retired
# pool.next() raises "No available routes" and the whole scan dies. A store
# scan runs for many minutes, and datacenter IPs get unblocked on their own.
#
# So a disabled route is now quarantined rather than destroyed: after
# PROXY_REVIVE_SECS it comes back on probation with its counters cleared. If it
# is still blocked it costs exactly one request to find out and is quarantined
# again, with the interval backing off each time.
PROXY_REVIVE_SECS = max(0, int(os.getenv("PROXY_REVIVE_SECS", "300")))
PROXY_REVIVE_BACKOFF_MAX = max(1, int(os.getenv("PROXY_REVIVE_BACKOFF_MAX", "4")))

# How few healthy proxy routes count as "the pool is not usable", and what to do
# about it. See the note at the proxy-only check in main().
PROXY_ONLY_MIN_HEALTHY = max(1, int(os.getenv("PROXY_ONLY_MIN_HEALTHY", "1")))
PROXY_ONLY_STRICT = os.getenv("PROXY_ONLY_STRICT", "0") == "1"

# Per-route rate limit (requests per second per proxy/route)
PER_PROXY_RPS = float(os.getenv("PER_PROXY_RPS", "1.0"))
PER_PROXY_MIN_INTERVAL = 0.0 if PER_PROXY_RPS <= 0 else (1.0 / PER_PROXY_RPS)

# Endpoint: www.homedepot.com GraphQL gateway (more reliable than apionline)
SEARCH_URL = f"{HD_API_BASE}?opname=searchModel"

# Transport.
#
# The gateway fingerprints the TLS handshake, so the library that makes the
# connection decides whether anything works at all. Measured against
# searchModel from one IP with an otherwise identical header set:
#
#   httpx            206 GenericError   (Python's TLS is not Chrome's)
#   plain curl       depends on the build -- 200 from macOS curl 8.7
#                    (SecureTransport/LibreSSL), and the 403 recorded in
#                    ARCHITECTURE.md from a curl linked against OpenSSL
#   curl_cffi        200, by impersonating chrome146 on the wire
#
# So "curl" is not a transport whose behaviour survives a change of host, and
# httpx does not work at all. curl_cffi is the one that is stable by design,
# and it is what itemsearchworking, find_stores and hd_scan already use --
# stockcheck was the odd one out.
#
# It is also considerably faster here, because the curl path forks a process
# per request and then runs it on asyncio's default thread pool, which caps at
# min(32, cpu+4) no matter what --concurrency says. Measured at 48-way
# concurrency: 31.7 req/s via curl subprocesses, 72.4 req/s via curl_cffi's
# AsyncSession -- 2.3x, and the gap widens as concurrency rises (/getdeals asks
# for 160).
# Impersonation target. "chrome" tracks curl_cffi's DEFAULT_CHROME, which is the
# version browser_identity.CHROME_MAJOR is required to match -- see the note
# there. Pinning a specific build (e.g. chrome146) is possible but then two
# constants have to be bumped together instead of one.
CFFI_IMPERSONATE = browser_identity.impersonate_target()
_TRANSPORT = os.getenv("HD_HTTP_TRANSPORT", "curl_cffi").strip().lower()
USE_CURL_CFFI = _TRANSPORT in ("curl_cffi", "curlcffi", "cffi")
USE_CURL = _TRANSPORT == "curl"
CURL_BIN = "curl"
# NOTE: CURL_CONNECT_TIMEOUT_SECS, CURL_TIMEOUT_SECS_PROXY, CURL_TIMEOUT_SECS_DIRECT
# are already set from env vars above (lines 61-64).  Do NOT re-assign them here.
CURL_FORCE_HTTP1 = os.getenv("CURL_FORCE_HTTP1", "0") == "1"  # keep HTTP/2 by default

# Logging setup (base)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("stockcheck")


def _get_uc_version_main() -> Optional[int]:
    """
    Chrome major to pin undetected-chromedriver to, or None to let it decide.

    Delegates to browser_identity, which is the single source for this and
    caches the answer -- these detectors shell out to the Chrome binary, and
    this is called once per browser worker. There were four near-identical
    copies of this logic, disagreeing about how to treat a malformed
    HD_CHROME_VERSION.
    """
    return browser_identity.local_chrome_major()


@contextlib.contextmanager
def _uc_startup_lock():
    support_dir = os.path.join(
        os.path.expanduser("~"),
        "Library",
        "Application Support",
        "undetected_chromedriver",
    )
    os.makedirs(support_dir, exist_ok=True)
    lock_path = os.path.join(support_dir, ".startup.lock")
    with open(lock_path, "a+", encoding="utf-8") as lock_fp:
        fcntl.flock(lock_fp.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_fp.fileno(), fcntl.LOCK_UN)

# ------------------------------------------------------------------------------
# ------------------------------ HEADERS / COOKIES -----------------------------
# ------------------------------------------------------------------------------
# Cookie note:
# This request style mirrors a working browser curl. It typically works without cookies,
# but you can still provide Cookie via HD_COOKIE if needed.
COOKIE_HEADER: Optional[str] = os.getenv("HD_COOKIE") or os.getenv("COOKIE_HEADER")

STORE_FILTER = os.getenv("HD_STORE_FILTER", "ALL")

# Distinct from hd_headers' HD_X_CURRENT_URL, which means "/" for item lookups.
# One name controlling two different settings meant that setting it for one
# module silently changed the other. The old name is still honoured so existing
# deployments keep their behaviour.
DEFAULT_CURRENT_URL = os.getenv("HD_X_CURRENT_URL_SCAN", os.getenv("HD_X_CURRENT_URL", "/b/N-5yc1vZbejk"))

# ------------------------------------------------------------------------------
# ------------------------------ LOGGING HELPERS -------------------------------
# ------------------------------------------------------------------------------
_REQUEST_COUNTER = itertools.count(1)

# Signal-logging helpers
_signal_seen_keys: set = set()
# No lock needed: all callers run in the same event-loop thread and this
# function is synchronous (no yield points), so the check-then-add is atomic
# from the event loop's perspective.

def log_signal_found(signal: dict):
    """Log penny/clearance signals as they are discovered (deduped)."""
    try:
        key = (str(signal.get("itemId") or ""), str(signal.get("type") or ""))
        if not key[0] or not key[1]:
            return
        if key in _signal_seen_keys:
            return
        _signal_seen_keys.add(key)

        c = signal.get("clearance") or {}
        pct = c.get("percentageOff")
        qty = signal.get("storeQuantity")
        price = signal.get("price")
        label = (signal.get("label") or "").strip()
        navp = signal.get("navParam")

        extra = []
        if pct is not None:
            extra.append(f"pctOff={pct}")
        if price is not None:
            extra.append(f"price={price}")
        if qty is not None:
            extra.append(f"qty={qty}")
        if navp:
            extra.append(f"nav={navp}")

        # NOTE: Terminal signal spam is disabled by default.
        # Enable with LOG_SIGNALS=1 if you ever want per-item output again.
        if os.getenv("LOG_SIGNALS", "0") == "1":
            logger.info(
                f"[SIGNAL] type={signal.get('type')} itemId={signal.get('itemId')} "
                + (" ".join(extra) if extra else "")
                + (f' label="{label[:80]}"' if label else "")
            )

        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(f"[SIGNAL] json=\n{_pretty_json_str(signal)}")
    except Exception as e:        
        logger.error(f"Error logging signal: {e}")

def setup_logging(debug: bool, user_id: str):
    if debug:
        logger.setLevel(logging.DEBUG)
        # Keep DEBUG noise out of the console; write it to api_debug.<user_id>.log instead.
        if os.getenv("DEBUG_CONSOLE", "0") != "1":
            for h in logging.getLogger().handlers:
                h.setLevel(logging.INFO)
        if not any(
            isinstance(h, logging.FileHandler)
            and os.path.basename(str(getattr(h, "baseFilename", ""))).startswith("api_debug.")
            for h in logger.handlers
        ):
            fh = logging.FileHandler(f"api_debug.{user_id}.log")
            fh.setLevel(logging.DEBUG)
            fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
            logger.addHandler(fh)
        logger.debug(f"Debug logging enabled → api_debug.{user_id}.log")


def mask_headers_for_log(h: Dict[str, str]) -> Dict[str, str]:
    masked = dict(h)
    for k in list(masked.keys()):
        lk = k.lower()
        if lk in ("cookie", "authorization", "x-thd-customer-token", "x-api-cookies"):
            v = masked.get(k)
            if v:
                masked[k] = f"<len={len(str(v))}>"
    return masked


def mask_proxy_for_log(proxy: Optional[str]) -> str:
    if not proxy:
        return "DIRECT"
    try:
        u = urlsplit(proxy)
        host = u.hostname or ""
        port = u.port
        if host:
            return f"{host}:{port}" if port else host
    except Exception:
        pass
    try:
        return proxy.rsplit("@", 1)[-1]
    except Exception:
        return "<proxy>"


def _preview_bytes(b: bytes, limit: int = 260) -> str:
    if not b:
        return ""
    s = b[:limit].decode("utf-8", "replace")
    s = re.sub(r"\s+", " ", s).strip()
    return s


# Debug pretty-print controls
DEBUG_PRETTY_IO = os.getenv("DEBUG_PRETTY_IO", "1") == "1"
DEBUG_PRETTY_MAX_CHARS = int(os.getenv("DEBUG_PRETTY_MAX_CHARS", "200000"))
# Whether debug logs print cookies and secret headers verbatim. Off by
# default: this used to default on, so any run with debug logging enabled
# wrote live session cookies to api_debug.log. Set DEBUG_LOG_SENSITIVE=1 for a
# single deliberate session, and do not paste the result anywhere.
DEBUG_LOG_SENSITIVE = os.getenv("DEBUG_LOG_SENSITIVE", "0") == "1"

def _pretty_json_str(obj, max_chars: int = DEBUG_PRETTY_MAX_CHARS) -> str:
    try:
        s = orjson.dumps(obj, option=orjson.OPT_INDENT_2).decode("utf-8")
    except Exception:
        s = str(obj)
    if max_chars and len(s) > max_chars:
        extra = len(s) - max_chars
        s = s[:max_chars] + f"\n<... truncated {extra} chars ...>"
    return s

def _pretty_body_str(body: bytes, max_chars: int = DEBUG_PRETTY_MAX_CHARS) -> str:
    if not body:
        return ""
    try:
        obj = orjson.loads(body)
        return _pretty_json_str(obj, max_chars=max_chars)
    except Exception:
        s = body.decode("utf-8", "replace")
        if max_chars and len(s) > max_chars:
            extra = len(s) - max_chars
            s = s[:max_chars] + f"\n<... truncated {extra} chars ...>"
        return s

_CACHED_HEADERS: Optional[Dict[str, str]] = None


def get_request_headers() -> Dict[str, str]:
    """
    Build headers once and reuse across requests.

    Uses desktop Chrome headers which work more reliably than mobile.
    Key differences:
    - Uses www.homedepot.com endpoint (same-origin)
    - Includes sec-ch-ua and sec-fetch-* headers
    - Uses B2B customer type headers
    """
    global _CACHED_HEADERS
    if _CACHED_HEADERS is not None:
        return _CACHED_HEADERS

    headers = build_desktop_headers(
        # See the note on DEFAULT_CURRENT_URL: hd_headers reads
        # HD_EXPERIENCE_SEARCH as "general-merchandise", so sharing the name
        # made the knob mean two different things.
        experience=os.getenv("HD_EXPERIENCE_SCAN", os.getenv("HD_EXPERIENCE_SEARCH", "b2b-pip-desktop")),
        user_agent=os.getenv("HD_USER_AGENT", DEFAULT_DESKTOP_UA),
    )
    if COOKIE_HEADER:
        headers["cookie"] = COOKIE_HEADER
    _CACHED_HEADERS = headers
    return headers

# ------------------------------------------------------------------------------
# ------------------------------ FILE HELPERS ----------------------------------
# ------------------------------------------------------------------------------
_write_lock = threading.Lock()

def ensure_files_exist(paths: List[str]):
    for path in paths:
        if not os.path.exists(path):
            open(path, "w", encoding="utf-8").close()
            logger.debug(f"Created missing file: {path}")

def append_json_line(filepath, obj):
    line = orjson.dumps(obj).decode("utf-8")
    with _write_lock:
        with open(filepath, "a", encoding="utf-8") as f:
            f.write(line + "\n")

def append_text_line(filepath, line):
    with _write_lock:
        with open(filepath, "a", encoding="utf-8") as f:
            f.write(line + "\n")


def remove_duplicates_from_file(filepath):
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            lines = f.readlines()
        unique = list(dict.fromkeys(l.strip() for l in lines if l.strip()))
        with open(filepath, "w", encoding="utf-8") as f:
            f.write("\n".join(unique) + ("\n" if unique else ""))
        logger.info(f"De-duplicated {filepath}: {len(lines)} → {len(unique)} lines.")
    except Exception as e:
        logger.error(f"Error de-duplicating {filepath}: {e}")

# ------------------------------------------------------------------------------
# ------------------------------ LOAD NAV PARAMS -------------------------------
# ------------------------------------------------------------------------------


def _normalize_nav_key(nav_param: str) -> str:
    nav_param = (nav_param or "").strip()
    if nav_param.startswith("N-"):
        nav_param = nav_param[2:]
    # Old script sometimes wrote an in-stock facet into the scanned file.
    if nav_param.endswith("Z1z175a5"):
        nav_param = nav_param[:-8]
    return nav_param


# Normalize a navParam for scanning (always ends with in-stock facet, always N- prefix)
def normalize_nav_for_scan(nav_param: str) -> str:
    """Normalize a navParam for scanning.

    - Ensures it is prefixed with `N-`
    - Ensures it ends with the in-stock facet suffix (Z1z175a5)
    - Avoids double-appending the suffix
    """
    s = (nav_param or "").strip()
    if s.startswith("N-"):
        s = s[2:]
    # Remove existing suffix (if present) before re-appending.
    if s.endswith(IN_STOCK_SUFFIX):
        s = s[:-len(IN_STOCK_SUFFIX)]
    s = s + IN_STOCK_SUFFIX
    return "N-" + s


def load_nav_params(limit: Optional[int] = None) -> List[str]:
    all_params: List[str] = []
    try:
        with open(NAVPARAMS_FILE, "r", encoding="utf-8") as f:
            all_params = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        logger.error(f"{NAVPARAMS_FILE} not found.")
        return []

    # De-dup while preserving order
    all_params = list(dict.fromkeys(all_params))
    if limit is not None and limit > 0:
        all_params = all_params[:limit]

    logger.info(f"Loaded {len(all_params)} nav params to process.")
    return all_params

# ------------------------------------------------------------------------------
# ------------------------------ GRAPHQL (QUERY) -------------------------------
# ------------------------------------------------------------------------------
# SearchModel query (B2B web gateway style). Includes paging + the fields used for
# penny/clearance classification and store-level quantity.
MIN_QUERY = """
query searchModel(
  $storefilter: StoreFilter = ALL
  $keyword: String
  $navParam: String
  $storeId: String
  $additionalSearchParams: AdditionalParams
  $startIndex: Int
  $pageSize: Int
) {
  searchModel(
    storefilter: $storefilter
    keyword: $keyword
    navParam: $navParam
    storeId: $storeId
    additionalSearchParams: $additionalSearchParams
  ) {
    searchReport { totalProducts pageSize startIndex }
    products(startIndex: $startIndex, pageSize: $pageSize) {
      itemId
      dataSources
      identifiers { itemId storeSkuNumber brandName canonicalUrl productLabel }
      media { images { url } }
      info { productDepartment }
      pricing(storeId: $storeId) {
        value
        original
        clearance { dollarOff percentageOff value }
      }
      fulfillment {
        anchorStoreStatusType
        fulfillmentOptions {
          services {
            locations {
              type locationId
              inventory { quantity isInStock isOutOfStock }
            }
          }
        }
      }
    }
  }
}
"""


def create_search_payload(store_id: str, nav_param: str, multi_store_ids: List[str],
                          start_index: int, page_size: int) -> dict:
    nav_param = normalize_nav_for_scan(nav_param)
    return {
        "operationName": "searchModel",
        "query": MIN_QUERY,
        "variables": {
            "storeId": store_id,
            "navParam": nav_param,
            "storefilter": STORE_FILTER,
            "keyword": None,
            # Match the old multi-store semantics (optional; keep for compatibility)
            "additionalSearchParams": {"multiStoreIds": multi_store_ids if multi_store_ids else [store_id]},
            "startIndex": start_index,
            "pageSize": page_size,
        },
    }


def deep_get(d: dict, path: str, default=None):
    cur = d
    for key in path.split("."):
        if isinstance(cur, dict) and key in cur:
            cur = cur[key]
        else:
            return default
    return cur


def extract_products(data: dict) -> list:
    if not isinstance(data, dict):
        return []
    candidates = [
        ["data", "searchModel", "products"],
        ["data", "searchModel", "products", "results"],
        ["data", "searchModel", "searchResults", "products"],
        ["data", "searchModelV2", "products"],
        ["data", "searchModelV2", "products", "results"],
    ]
    for path in candidates:
        cur = data
        ok = True
        for p in path:
            if isinstance(cur, dict) and p in cur:
                cur = cur[p]
            else:
                ok = False
                break
        if not ok:
            continue
        if isinstance(cur, list):
            return cur
        if isinstance(cur, dict):
            for k in ("results", "items", "itemList", "products"):
                if isinstance(cur.get(k), list):
                    return cur[k]
    return []


def extract_total_products(data: dict) -> Optional[int]:
    return deep_get(data, "data.searchModel.searchReport.totalProducts")


async def validate_proxies(proxies: List[str], store_id: str, multi_store_ids: List[str]) -> List[str]:
    """
    Filter out dead/blocked proxies with a quick searchModel probe.
    This drastically reduces curl exit 28 timeouts and 206 GenericError spam.
    """
    if not proxies or not PROXY_VALIDATE:
        return proxies

    test_nav = os.getenv("PROXY_VALIDATE_NAVPARAM", "N-5yc1vZbejk")
    test_payload = create_search_payload(
        store_id=store_id,
        nav_param=test_nav,
        multi_store_ids=multi_store_ids if multi_store_ids else [store_id],
        start_index=0,
        page_size=1,
    )

    keep_untested = os.getenv("PROXY_VALIDATE_KEEP_UNTESTED", "0") == "1"
    limit = PROXY_VALIDATE_LIMIT if PROXY_VALIDATE_LIMIT > 0 else len(proxies)
    to_test = proxies[:limit]
    kept: List[str] = []

    local_sem = asyncio.Semaphore(max(1, PROXY_VALIDATE_CONCURRENCY))

    async def probe(p: str) -> Tuple[str, bool, Optional[str]]:
        async with local_sem:
            req_id = next(_REQUEST_COUNTER)
            label = mask_proxy_for_log(p)
            started = time.perf_counter()
            try:
                if logger.isEnabledFor(logging.DEBUG):
                    vars_json = orjson.dumps(test_payload.get("variables", {})).decode("utf-8")
                    logger.debug(f"[REQ {req_id:06d}] stage=proxy-validate route={label} op=searchModel vars={vars_json}")

                status, body, _err = await _post_json(test_payload, p)
                elapsed_ms = int((time.perf_counter() - started) * 1000)
                if status != 200:
                    if logger.isEnabledFor(logging.DEBUG):
                        logger.debug(
                            f"[RES {req_id:06d}] stage=proxy-validate route={label} status={status} "
                            f"ms={elapsed_ms} bytes={len(body or b'')} preview=\"{_preview_bytes(body)}\""
                        )
                    return p, False, f"status={status}"
                data = _json_loads_fast(body or b"{}")
                ok = bool(deep_get(data, "data.searchModel"))
                if logger.isEnabledFor(logging.DEBUG):
                    errs = data.get("errors") or []
                    total = extract_total_products(data)
                    prods = extract_products(data)
                    logger.debug(
                        f"[RES {req_id:06d}] stage=proxy-validate route={label} status={status} ms={elapsed_ms} "
                        f"bytes={len(body or b'')} gqlErrors={len(errs)} products={len(prods)} total={total} ok={ok}"
                    )

                return p, ok, None if ok else "missing data.searchModel"
            except Exception as e:
                elapsed_ms = int((time.perf_counter() - started) * 1000)
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug(f"[RES {req_id:06d}] stage=proxy-validate route={label} error=\"{e}\" ms={elapsed_ms}")
                return p, False, str(e)

    tasks = [asyncio.create_task(probe(p)) for p in to_test]
    for fut in asyncio.as_completed(tasks):
        p, ok, reason = await fut
        if ok:
            kept.append(p)
        else:
            logger.debug(f"[proxy-validate] drop {mask_proxy_for_log(p)}: {reason}")

    untested = proxies[limit:] if limit < len(proxies) else []
    kept_tested = len(kept)
    dropped_tested = len(to_test) - kept_tested

    if untested and keep_untested:
        kept.extend(untested)
        logger.info(f"Proxy validation: tested={len(to_test)} kept_tested={kept_tested} dropped_tested={dropped_tested} untested_kept={len(untested)} total_routes={len(kept)}")
    else:
        logger.info(f"Proxy validation: tested={len(to_test)} kept_tested={kept_tested} dropped_tested={dropped_tested} untested_dropped={len(untested)} total_routes={len(kept)}")
    return kept


def find_store_qty(prod: dict, store_id: str) -> Optional[dict]:
    ful = prod.get("fulfillment") or {}
    if not isinstance(ful, dict):
        return None
    for opt in (ful.get("fulfillmentOptions") or []):
        if not isinstance(opt, dict):
            continue
        for svc in (opt.get("services") or []):
            if not isinstance(svc, dict):
                continue
            for loc in (svc.get("locations") or []):
                if not isinstance(loc, dict):
                    continue
                if (loc.get("type") == "store" and str(loc.get("locationId")) == str(store_id)):
                    inv = loc.get("inventory") or {}
                    if not isinstance(inv, dict):
                        continue
                    return {
                        "quantity": inv.get("quantity"),
                        "isInStock": inv.get("isInStock"),
                        "isOutOfStock": inv.get("isOutOfStock"),
                    }
    return None


def _first_image_url(prod: dict) -> Optional[str]:
    """First usable product image, or None. Home Depot templates the size into
    the URL with a <SIZE> placeholder that has to be substituted."""
    images = deep_get(prod, "media.images") or []
    for img in images:
        url = (img or {}).get("url")
        if url:
            return str(url).replace("<SIZE>", "400")
    return None


def slim_product(prod: dict, store_id: str, navp: str, item_type: str) -> dict:
    identifiers = prod.get("identifiers") or {}
    pricing = prod.get("pricing") or {}
    clearance = pricing.get("clearance")
    ful = prod.get("fulfillment") or {}
    store_inv = find_store_qty(prod, store_id) or {}
    return {
        "itemId": identifiers.get("itemId") or prod.get("itemId"),
        "sku": identifiers.get("storeSkuNumber"),
        "brand": identifiers.get("brandName"),
        "label": identifiers.get("productLabel"),
        "url": identifiers.get("canonicalUrl"),
        # The query already asks for media.images.url and this dropped it, so
        # anything downstream wanting a picture had to re-fetch the product.
        # Auto-deals posts one, and re-fetching costs a request per lead through
        # a gateway that is refusing the cheap transport.
        "image": _first_image_url(prod),
        "dept": deep_get(prod, "info.productDepartment"),
        "navParam": navp,
        "pricing": {
            "value": pricing.get("value"),
            "original": pricing.get("original"),
            "clearance": clearance if clearance else None,
        },
        "fulfillment": {
            "anchorStoreStatusType": ful.get("anchorStoreStatusType"),
            "storeQuantity": store_inv.get("quantity"),
            "isInStock": store_inv.get("isInStock"),
        },
        "signal": item_type if item_type in ("clearance", "penny") else None,
    }


def build_signal(slim: dict) -> dict:
    return {
        "itemId": slim.get("itemId"),
        "sku": slim.get("sku"),
        "type": slim.get("signal"),
        "price": deep_get(slim, "pricing.value"),
        "original": deep_get(slim, "pricing.original"),
        "clearance": deep_get(slim, "pricing.clearance"),
        "anchorStoreStatusType": deep_get(slim, "fulfillment.anchorStoreStatusType"),
        "storeQuantity": deep_get(slim, "fulfillment.storeQuantity"),
        "navParam": slim.get("navParam"),
        "label": slim.get("label"),
        "url": slim.get("url"),
    }


def classify_item(prod: dict) -> Tuple[str, Optional[dict]]:
    pricing = prod.get("pricing") or {}
    fulfillment = prod.get("fulfillment") or {}
    clearance = pricing.get("clearance")
    anchor = fulfillment.get("anchorStoreStatusType")
    if anchor == "CLEARANCE" and not clearance:
        return "penny", None
    if clearance:
        return "clearance", clearance
    return "regular", None

# ------------------------------------------------------------------------------
# ------------------------------ PROXY SUPPORT ---------------------------------
# ------------------------------------------------------------------------------


def _normalize_proxy_line(raw: str) -> Optional[str]:
    s = (raw or "").strip()
    if not s or s.startswith("#"):
        return None

    # Handle URL-style proxies first (e.g. http://user:pass@host:port).
    if "://" in s:
        p = urlsplit(s)
        if not p.hostname or not p.port:
            return None
        scheme = (p.scheme or "http").lower()
        if p.username is not None:
            user = quote(p.username, safe="")
            pwd = quote(p.password or "", safe="")
            return f"{scheme}://{user}:{pwd}@{p.hostname}:{p.port}"
        return f"{scheme}://{p.hostname}:{p.port}"

    # Handle user:pass@host:port (missing scheme).
    if "@" in s:
        return _normalize_proxy_line(f"http://{s}")

    # Handle host:port:user:pass and host:port formats.
    parts = s.split(":", 3)
    if len(parts) == 4:
        host, port, user, pwd = parts
        try:
            int(port)
        except Exception:
            return None
        return f"http://{quote(user, safe='')}:{quote(pwd, safe='')}@{host}:{port}"
    if len(parts) == 2:
        host, port = parts
        try:
            int(port)
        except Exception:
            return None
        return f"http://{host}:{port}"
    return None


# Absolute default. A bare "proxies.txt" resolves only while the process CWD is
# the repo root; under systemd (or any launcher with its own WorkingDirectory)
# the file is simply not found, load_proxies returns [], and the scan silently
# runs with no proxy pool at all -- from a single IP, which is exactly the
# condition the pool exists to avoid. There is no error to notice: the warning
# is one line in a scanner subprocess's log.
DEFAULT_PROXY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxies.txt")


def load_proxies(proxy_file=None, limit=MAX_PROXIES) -> List[str]:
    proxy_file = proxy_file or DEFAULT_PROXY_FILE
    proxies: List[str] = []
    if not os.path.exists(proxy_file):
        logging.warning(f"Proxy file {proxy_file} not found")
        return proxies
    with open(proxy_file, "r", encoding="utf-8") as f:
        for line in f:
            proxy = _normalize_proxy_line(line)
            if not proxy:
                continue
            proxies.append(proxy)
    before = len(proxies)
    proxies = list(dict.fromkeys(proxies))  # de-dup while preserving order
    # Randomize selection so runs don't always hit the same top-of-file proxies.
    random.shuffle(proxies)
    if limit and len(proxies) > limit:
        proxies = proxies[:limit]
    logging.info(f"Loaded {len(proxies)} proxies from {proxy_file} (dedup {before}→{len(proxies)})")
    return proxies


def _assign_worker_proxies_random(proxies: List[Optional[str]], worker_count: int) -> List[Optional[str]]:
    """
    Assign proxies to workers using randomized selection per scan run.
    If there are fewer proxies than workers, reuse random proxies for remaining workers.
    """
    if worker_count <= 0:
        return []
    if not proxies:
        return [None] * worker_count

    pool = list(proxies)
    random.shuffle(pool)

    if len(pool) >= worker_count:
        return pool[:worker_count]

    assigned = list(pool)
    for _ in range(worker_count - len(pool)):
        assigned.append(random.choice(pool))
    return assigned


# ------------------------------------------------------------------------------
# ------------------------------ PROXY POOL -----------------------------------
# ------------------------------------------------------------------------------


class ProxyPool:
    """
    Randomized proxy pool with per-proxy cooldown. Includes a DIRECT option.
    """

    def __init__(self, proxies: List[str], allow_direct_fallback: bool):
        self.labels: List[str] = []
        self.proxies: List[Optional[str]] = []
        self.route_sems: List[asyncio.Semaphore] = []
        self.cooldown_until: Dict[int, float] = {}   # idx -> unix ts
        self.fail_counts: Dict[int, int] = {}        # idx -> consecutive failures
        self.disabled: Dict[int, str] = {}           # idx -> reason
        self.direct_idx: Optional[int] = None
        self.disable_log_count = 0
        self.revive_at: Dict[int, float] = {}        # idx -> unix ts to un-quarantine
        self.disable_rounds: Dict[int, int] = {}     # idx -> times quarantined
        # If true, DIRECT is only used when no proxy route is immediately available.
        self.direct_fallback_only: bool = os.getenv("DIRECT_FALLBACK_ONLY", "1") == "1"
        self.generic206_counts: Dict[int, int] = {}  # idx -> consecutive 206 GenericError

        for p in (proxies or []):
            self.labels.append(f"route#{len(self.labels)} {mask_proxy_for_log(p)}")
            self.proxies.append(p)

        if allow_direct_fallback or not proxies:
            self.labels.append(f"route#{len(self.labels)} DIRECT")
            self.proxies.append(None)
            self.direct_idx = len(self.proxies) - 1

        for p in self.proxies:
            cap = DIRECT_ROUTE_CONCURRENCY if p is None else PER_ROUTE_CONCURRENCY
            self.route_sems.append(asyncio.Semaphore(cap))

        # Per-route rate limiter state (enforces ~PER_PROXY_RPS per route)
        self._rate_next: Dict[int, float] = {i: 0.0 for i in range(len(self.proxies))}
        self._rate_locks: List[asyncio.Lock] = [asyncio.Lock() for _ in range(len(self.proxies))]

        route_order = list(range(len(self.proxies)))
        random.shuffle(route_order)
        self._cycle = itertools.cycle(route_order)
        logger.info(f"ProxyPool initialized: {len(self.proxies)} route(s). "
                    f"Direct={'yes' if None in self.proxies else 'no'}")

    async def aclose(self):
        return

    def _revive_due(self, now: float) -> None:
        """Return quarantined routes to service once their timer expires."""
        if not self.disabled or PROXY_REVIVE_SECS <= 0:
            return
        for idx in [i for i, due in self.revive_at.items() if due <= now and i in self.disabled]:
            reason = self.disabled.pop(idx, "")
            self.revive_at.pop(idx, None)
            self.generic206_counts.pop(idx, None)
            self.fail_counts.pop(idx, None)
            self.cooldown_until.pop(idx, None)
            logger.info(f"[PROXY] Reviving quarantined route ({self.labels[idx]}) after {reason}")

    def healthy_route_count(self) -> int:
        """Routes not currently quarantined -- DIRECT included."""
        return sum(1 for i in range(len(self.proxies)) if i not in self.disabled)

    def next(self) -> Tuple[int, Optional[str]]:
        now = time.time()
        self._revive_due(now)

        best_idx: Optional[int] = None
        best_eta = float("inf")

        def consider(i: int) -> Optional[float]:
            nonlocal best_idx, best_eta
            if i in self.disabled:
                return None
            eta = self.cooldown_until.get(i, 0.0)
            if eta < best_eta:
                best_eta = eta
                best_idx = i
            return eta

        # Pass 1: try a ready proxy route (skip DIRECT when configured as fallback-only).
        for _ in range(len(self.proxies)):
            idx = next(self._cycle)
            if self.direct_fallback_only and self.direct_idx is not None and idx == self.direct_idx:
                continue
            eta = consider(idx)
            if eta is not None and eta <= now:
                return idx, self.proxies[idx]

        # No ready proxy route. If DIRECT exists and is ready, use it.
        if self.direct_idx is not None:
            eta = consider(self.direct_idx)
            if eta is not None and eta <= now:
                return self.direct_idx, self.proxies[self.direct_idx]

        # Otherwise, return the earliest ETA among remaining routes (proxy or DIRECT).
        if best_idx is not None:
            return best_idx, self.proxies[best_idx]

        # Everything is quarantined. Rather than killing the scan, pull back the
        # route whose quarantine expires soonest and let it serve on probation;
        # the caller already sleeps until any cooldown elapses. Raising here
        # aborted a scan that had merely hit a rough patch.
        if self.revive_at:
            soonest = min(self.revive_at, key=lambda i: self.revive_at[i])
            self.disabled.pop(soonest, None)
            self.revive_at.pop(soonest, None)
            self.generic206_counts.pop(soonest, None)
            self.fail_counts.pop(soonest, None)
            self.cooldown_until[soonest] = max(
                self.cooldown_until.get(soonest, 0.0), now + PROXY_COOLDOWN_SECS
            )
            logger.warning(
                "[PROXY] All routes quarantined; early-reviving %s on probation",
                self.labels[soonest],
            )
            return soonest, self.proxies[soonest]

        raise RuntimeError("No available routes (all routes disabled)")

    def mark_bad(self, idx: int):
        if idx in self.disabled:
            return
        # When many concurrent tasks hit the same route, multiple failures can
        # arrive at once. If we already cooled this route down, don't keep
        # escalating the penalty (it creates long, noisy cooldowns like 360s).
        now = time.time()
        if self.cooldown_until.get(idx, 0.0) > now:
            return

        cnt = self.fail_counts.get(idx, 0) + 1
        self.fail_counts[idx] = cnt
        penalty = PROXY_COOLDOWN_SECS * min(6, 2 ** (cnt - 1))
        self.cooldown_until[idx] = now + penalty
        logger.debug(f"[PROXY] Mark bad ({self.labels[idx]}), cooldown {int(penalty)}s")

    def mark_good(self, idx: int):
        if idx in self.disabled:
            return
        if idx in self.fail_counts:
            del self.fail_counts[idx]
        if idx in self.cooldown_until:
            del self.cooldown_until[idx]
        if idx in self.generic206_counts:
            del self.generic206_counts[idx]

    def record_generic206(self, idx: int) -> int:
        """Increment and return consecutive 206 GenericError count for a route."""
        if idx in self.disabled:
            return 0
        n = self.generic206_counts.get(idx, 0) + 1
        self.generic206_counts[idx] = n
        return n

    def force_cooldown(self, idx: int, secs: int, reason: str = ""):
        """Ensure a route is cooled down for at least `secs` seconds."""
        if idx in self.disabled:
            return
        now = time.time()
        self.cooldown_until[idx] = max(self.cooldown_until.get(idx, 0.0), now + max(1, int(secs)))
        if reason:
            logger.debug(f"[PROXY] Cooldown ({self.labels[idx]}): {reason} {secs}s")


    def disable(self, idx: int, reason: str):
        """
        Quarantine a route.

        Never permanent while PROXY_REVIVE_SECS > 0: see the note there. DIRECT
        is never quarantined -- it is the last resort, and retiring it turns a
        degraded scan into a dead one.
        """
        if idx in self.disabled:
            return
        if idx == self.direct_idx:
            self.mark_bad(idx)
            return
        self.disabled[idx] = reason
        self.fail_counts.pop(idx, None)
        self.cooldown_until.pop(idx, None)
        if PROXY_REVIVE_SECS > 0:
            rounds = self.disable_rounds.get(idx, 0) + 1
            self.disable_rounds[idx] = rounds
            backoff = min(PROXY_REVIVE_BACKOFF_MAX, 2 ** (rounds - 1))
            self.revive_at[idx] = time.time() + PROXY_REVIVE_SECS * backoff
        self.disable_log_count += 1
        msg = f"[PROXY] Disabled route ({self.labels[idx]}): {reason} total_disabled={self.disable_log_count}"
        if self.disable_log_count <= PROXY_DISABLE_LOG_LIMIT or self.disable_log_count % 100 == 0:
            logger.info(msg)
        else:
            logger.debug(msg)

    async def wait_rate_limit(self, idx: int):
        """Ensure we do not exceed PER_PROXY_RPS request starts per route."""
        if PER_PROXY_RPS <= 0:
            return
        try:
            lock = self._rate_locks[idx]
        except Exception:
            return

        # Reserve a start-time slot under a lock so concurrent tasks are evenly spaced.
        async with lock:
            now = time.time()
            earliest = float(self._rate_next.get(idx, 0.0))
            wait_for = max(0.0, earliest - now)

            # Reserve the next slot
            self._rate_next[idx] = max(now, earliest) + float(PER_PROXY_MIN_INTERVAL)

        if wait_for > 0:
            await asyncio.sleep(wait_for)

# ------------------------------------------------------------------------------
# ------------------------------ HTTPX HELPERS ---------------------------------
# ------------------------------------------------------------------------------
# Global request throttle. This was previously a bare annotation, which
# declares a type but binds no name -- so any path reaching fetch_search_page_async
# without scan_all() having run first raised NameError rather than doing
# something sensible. scan_all() still replaces it with one sized from the
# resolved config; this default only guarantees the name always exists.
# (Since 3.10 asyncio.Semaphore does not capture an event loop at construction,
# so building it at import time is safe.)
sem: asyncio.Semaphore = asyncio.Semaphore(ASYNC_CONCURRENCY)


class FetchError(RuntimeError):
    def __init__(self, message: str, *, status: Optional[int] = None, proxy_label: Optional[str] = None,
                 body_preview: Optional[str] = None):
        super().__init__(message)
        self.status = status
        self.proxy_label = proxy_label
        self.body_preview = body_preview


def _retry_decorator():
    """Tenacity retry wrapper for transient network/proxy failures."""
    return retry(
        reraise=True,
        stop=stop_after_attempt(MAX_RETRIES),
        wait=(wait_exponential(multiplier=0.6, min=0.5, max=8) + wait_random(0, 0.6)),
    )


def _json_loads_fast(b: bytes) -> dict:
    try:
        return orjson.loads(b)
    except Exception:
        return {}

def _curl_post_json_sync(payload: dict, proxy: Optional[str]) -> Tuple[int, bytes, str]:
    """
    Synchronous curl POST to SEARCH_URL. Returns (status_code, body_bytes, stderr_text).
    """
    headers = get_request_headers()
    cmd = [CURL_BIN, "--http1.1" if CURL_FORCE_HTTP1 else "--http2", "-sS", "-D", "-", "-X", "POST", SEARCH_URL]
    # Timeouts
    max_time = CURL_TIMEOUT_SECS_PROXY if proxy else CURL_TIMEOUT_SECS_DIRECT
    cmd += ["--connect-timeout", str(CURL_CONNECT_TIMEOUT_SECS), "--max-time", str(max_time)]
    if proxy:
        cmd += ["--proxy", proxy]
    for k, v in headers.items():
        cmd += ["-H", f"{k}: {v}"]
    body = orjson.dumps(payload)
    try:
        p = subprocess.run(
            cmd + ["--data-binary", "@-"],
            input=body,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=max_time + 2,
        )
    except subprocess.TimeoutExpired as e:
        return 0, b"", f"TimeoutExpired: {e}"

    stdout_text = p.stdout.decode("utf-8", "replace")
    stderr_text = p.stderr.decode("utf-8", "replace")

    # Split headers/body
    head = ""
    body_text = stdout_text
    if "\r\n\r\n" in stdout_text:
        parts = stdout_text.split("\r\n\r\n")
        head = "\r\n\r\n".join(parts[:-1])
        body_text = parts[-1]
    elif "\n\n" in stdout_text:
        parts = stdout_text.split("\n\n")
        head = "\n\n".join(parts[:-1])
        body_text = parts[-1]

    status = 0
    for line in head.splitlines():
        if line.startswith("HTTP/"):
            try:
                status = int(line.split()[1])
            except Exception:
                pass

    return status, body_text.encode("utf-8", "replace"), stderr_text


# Reuse HTTP/2 connections aggressively (one client per route).
_HTTPX_CLIENTS: Dict[str, httpx.AsyncClient] = {}
_HTTPX_CLIENTS_LOCK = threading.Lock()


def _make_httpx_client(proxy: Optional[str], timeout: httpx.Timeout, limits: httpx.Limits) -> httpx.AsyncClient:
    """Create an AsyncClient in a way that works across httpx versions."""
    headers = get_request_headers()
    # httpx>=0.28 uses `proxy=`. Older versions used `proxies=`.
    try:
        return httpx.AsyncClient(
            http2=True,
            headers=headers,
            proxy=proxy,
            timeout=timeout,
            limits=limits,
            follow_redirects=False,
        )
    except TypeError:
        return httpx.AsyncClient(
            http2=True,
            headers=headers,
            proxies=proxy,
            timeout=timeout,
            limits=limits,
            follow_redirects=False,
        )


def _get_httpx_client(proxy: Optional[str]) -> httpx.AsyncClient:
    key = proxy or "DIRECT"

    # Timeouts: keep the existing constants (they may be hard-coded above).
    max_time = float(CURL_TIMEOUT_SECS_PROXY if proxy else CURL_TIMEOUT_SECS_DIRECT)
    connect_timeout = float(CURL_CONNECT_TIMEOUT_SECS)
    timeout = httpx.Timeout(timeout=max_time, connect=connect_timeout)

    # Connection pool sizing: allow enough concurrency globally while still
    # letting the per-route semaphores do the real throttling.
    max_conns = max(ASYNC_CONCURRENCY * 2, 100)
    limits = httpx.Limits(max_connections=max_conns, max_keepalive_connections=max_conns)

    with _HTTPX_CLIENTS_LOCK:
        c = _HTTPX_CLIENTS.get(key)
        if c is not None:
            return c
        c = _make_httpx_client(proxy=proxy, timeout=timeout, limits=limits)
        _HTTPX_CLIENTS[key] = c
        return c


async def _close_httpx_clients():
    with _HTTPX_CLIENTS_LOCK:
        clients = list(_HTTPX_CLIENTS.values())
        _HTTPX_CLIENTS.clear()
    if not clients:
        return
    await asyncio.gather(*(c.aclose() for c in clients), return_exceptions=True)


# --------------------------------------------------------------------------
# curl_cffi transport (default). One AsyncSession per route, mirroring the
# per-proxy httpx client cache below.
#
# Sessions bind to the event loop that created them, and this scanner runs a
# single loop, so a plain dict guarded by the existing lock is enough.
# --------------------------------------------------------------------------
_CFFI_SESSIONS: Dict[str, "curl_cffi_requests.AsyncSession"] = {}
_CFFI_SESSIONS_LOCK = threading.Lock()


def _get_cffi_session(proxy: Optional[str]):
    key = proxy or "__direct__"
    with _CFFI_SESSIONS_LOCK:
        session = _CFFI_SESSIONS.get(key)
        if session is not None:
            return session
        # Per-route concurrency is already bounded by ProxyPool.route_sems; this
        # just needs to be large enough not to become a second, hidden limit.
        max_clients = max(4, ASYNC_CONCURRENCY)
        kwargs = {"max_clients": max_clients, "impersonate": CFFI_IMPERSONATE}
        if proxy:
            kwargs["proxies"] = {"http": proxy, "https": proxy}
        session = curl_cffi_requests.AsyncSession(**kwargs)
        _CFFI_SESSIONS[key] = session
        return session


async def _close_cffi_sessions():
    with _CFFI_SESSIONS_LOCK:
        sessions = list(_CFFI_SESSIONS.values())
        _CFFI_SESSIONS.clear()
    for session in sessions:
        try:
            await session.close()
        except Exception:
            logger.debug("failed closing a curl_cffi session", exc_info=True)


async def _cffi_post_json(payload: dict, proxy: Optional[str]) -> Tuple[int, bytes, str]:
    """POST JSON via curl_cffi with Chrome TLS impersonation."""
    session = _get_cffi_session(proxy)
    timeout = CURL_TIMEOUT_SECS_PROXY if proxy else CURL_TIMEOUT_SECS_DIRECT
    try:
        r = await session.post(
            SEARCH_URL,
            headers=get_request_headers(),
            data=orjson.dumps(payload),
            timeout=timeout,
        )
        return int(r.status_code), (r.content or b""), ""
    except Exception as e:
        # Surfaced to the caller as a route failure, same as the other
        # transports; ProxyPool decides what it means for the route.
        raise RuntimeError(f"curl_cffi error: {e}") from e


async def _post_json(payload: dict, proxy: Optional[str]) -> Tuple[int, bytes, str]:
    """POST JSON to the gateway. Returns (status_code, body_bytes, stderr_text)."""
    if USE_CURL_CFFI:
        return await _cffi_post_json(payload, proxy)
    if USE_CURL:
        return await asyncio.to_thread(_curl_post_json_sync, payload, proxy)

    client = _get_httpx_client(proxy)

    # Match curl behavior closely: send raw JSON bytes (not form-encoded).
    body = orjson.dumps(payload)
    try:
        r = await client.post(SEARCH_URL, content=body)
        return int(r.status_code), (r.content or b""), ""
    except httpx.TimeoutException as e:
        raise RuntimeError(f"httpx timeout: {e}") from e
    except httpx.HTTPError as e:
        raise RuntimeError(f"httpx error: {e}") from e


@_retry_decorator()
async def fetch_search_page_async(pool: ProxyPool,
                                  store_id: str, nav_param: str, multi_store_ids: List[str],
                                  start_index: int, page_size: int,
                                  stage: str = "page") -> Optional[dict]:
    if start_index < 0:
        return None
    payload = create_search_payload(store_id, nav_param, multi_store_ids, start_index, page_size)

    idx, proxy = pool.next()
    label = pool.labels[idx] if idx < len(pool.labels) else (proxy or "DIRECT")
    req_id = next(_REQUEST_COUNTER)
    started = time.perf_counter()
    vars_obj = payload.get("variables") or {}
    store_id_v = vars_obj.get("storeId")
    nav_v = vars_obj.get("navParam")
    start_v = vars_obj.get("startIndex")
    page_v = vars_obj.get("pageSize")

    if logger.isEnabledFor(logging.DEBUG):
        vars_json = orjson.dumps(vars_obj).decode("utf-8")
        logger.debug(
            f"[REQ {req_id:06d}] stage={stage} route={label} http=2 url={SEARCH_URL} "
            f"storeId={store_id_v} navParam={nav_v} startIndex={start_v} pageSize={page_v} op=searchModel vars={vars_json}"
        )
        if DEBUG_PRETTY_IO:
            hdrs = get_request_headers()
            # masked unless DEBUG_LOG_SENSITIVE=1 was set deliberately
            shown_hdrs = hdrs if DEBUG_LOG_SENSITIVE else mask_headers_for_log(hdrs)
            logger.debug(f"[REQ {req_id:06d}] stage={stage} route={label} headers=\n{_pretty_json_str(shown_hdrs)}")
            logger.debug(f"[REQ {req_id:06d}] stage={stage} route={label} payload=\n{_pretty_json_str(payload)}")

    # If all routes are cooling down, pool.next() returns the one with the
    # earliest ETA. In that case, wait instead of hammering a cooling route.
    eta = pool.cooldown_until.get(idx, 0.0)
    now = time.time()
    if eta > now:
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(f"[WAIT {req_id:06d}] stage={stage} route={label} sleep_ms={int((eta - now) * 1000)}")
        await asyncio.sleep(eta - now)

    # Per-route pacing: ~PER_PROXY_RPS request starts per proxy/route.
    await pool.wait_rate_limit(idx)
    try:
        # Global throttle (prevents bursting across all routes)
        async with sem:
            # Optional jitter to avoid machine-perfect timing patterns
            if ENABLE_GLOBAL_JITTER and GLOBAL_REQUEST_JITTER_MS_MAX > 0:
                lo = max(0, GLOBAL_REQUEST_JITTER_MS_MIN)
                hi = max(lo, GLOBAL_REQUEST_JITTER_MS_MAX)
                await asyncio.sleep(random.uniform(lo, hi) / 1000.0)

            async with pool.route_sems[idx]:
                status, body, err_text = await _post_json(payload, proxy)
    except Exception as e:
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                f"[RES {req_id:06d}] stage={stage} route={label} storeId={store_id_v} navParam={nav_v} "
                f"startIndex={start_v} pageSize={page_v} error=\"{e}\" ms={elapsed_ms}"
            )
        pool.mark_bad(idx)
        raise FetchError(str(e), proxy_label=label) from e

    elapsed_ms = int((time.perf_counter() - started) * 1000)
    if err_text and logger.isEnabledFor(logging.DEBUG):
        logger.debug(f"[RES {req_id:06d}] stage={stage} route={label} curl_stderr=\"{err_text[:200]}\"")


    # Handle auth/antibot as proxy failure
    if status in (401, 403, 407, 429):
        pool.mark_bad(idx)
        snippet = (body or b"")[:200].decode("utf-8", "replace")
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                f"[RES {req_id:06d}] stage={stage} route={label} storeId={store_id_v} navParam={nav_v} "
                f"startIndex={start_v} pageSize={page_v} status={status} ms={elapsed_ms} "
                f"bytes={len(body or b'')} preview=\"{_preview_bytes(body)}\""
            )
            if DEBUG_PRETTY_IO:
                logger.debug(f"[RES {req_id:06d}] stage={stage} route={label} body=\n{_pretty_body_str(body)}")
        raise FetchError("auth/antibot", status=status, proxy_label=label, body_preview=snippet)

    if status == 206:
        # 206 with GenericError is a very common "proxy got blocked" response.
        # Now: cooldown first, only disable after N consecutive hits.
        if proxy is not None and b"GenericError" in (body or b""):
            if idx in pool.disabled:
                snippet = (body or b"")[:200].decode("utf-8", "replace")
                raise FetchError("partial_content", status=status, proxy_label=label, body_preview=snippet)
            n206 = pool.record_generic206(idx)
            if n206 >= GENERICERROR_206_DISABLE_THRESHOLD:
                pool.disable(idx, f"206_GenericError_x{n206}")
            else:
                # Soft-block: back off hard, but don't permanently disable yet.
                pool.mark_bad(idx)
                pool.force_cooldown(idx, GENERICERROR_206_COOLDOWN_SECS, reason=f"206_GenericError x{n206}")
                logger.info(
                    f"[PROXY] 206 GenericError on ({label}) count={n206}/{GENERICERROR_206_DISABLE_THRESHOLD}; "
                    f"cooldown={GENERICERROR_206_COOLDOWN_SECS}s"
                )
        else:
            pool.mark_bad(idx)
        snippet = (body or b"")[:200].decode("utf-8", "replace")
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                f"[RES {req_id:06d}] stage={stage} route={label} storeId={store_id_v} navParam={nav_v} "
                f"startIndex={start_v} pageSize={page_v} status={status} ms={elapsed_ms} "
                f"bytes={len(body or b'')} preview=\"{_preview_bytes(body)}\""
            )
            if DEBUG_PRETTY_IO:
                logger.debug(f"[RES {req_id:06d}] stage={stage} route={label} body=\n{_pretty_body_str(body)}")
        raise FetchError("partial_content", status=status, proxy_label=label, body_preview=snippet)

    if status >= 500:
        pool.mark_bad(idx)
        snippet = (body or b"")[:200].decode("utf-8", "replace")
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                f"[RES {req_id:06d}] stage={stage} route={label} storeId={store_id_v} navParam={nav_v} "
                f"startIndex={start_v} pageSize={page_v} status={status} ms={elapsed_ms} "
                f"bytes={len(body or b'')} preview=\"{_preview_bytes(body)}\""
            )
            if DEBUG_PRETTY_IO:
                logger.debug(f"[RES {req_id:06d}] stage={stage} route={label} body=\n{_pretty_body_str(body)}")
        raise FetchError("server_error", status=status, proxy_label=label, body_preview=snippet)

    if status != 200:
        pool.mark_bad(idx)
        snippet = (body or b"")[:200].decode("utf-8", "replace")
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                f"[RES {req_id:06d}] stage={stage} route={label} storeId={store_id_v} navParam={nav_v} "
                f"startIndex={start_v} pageSize={page_v} status={status} ms={elapsed_ms} "
                f"bytes={len(body or b'')} preview=\"{_preview_bytes(body)}\""
            )
            if DEBUG_PRETTY_IO:
                logger.debug(f"[RES {req_id:06d}] stage={stage} route={label} body=\n{_pretty_body_str(body)}")
        raise FetchError("non_200", status=status, proxy_label=label, body_preview=snippet)

    pool.mark_good(idx)

    data = _json_loads_fast(body or b"{}")
    if not data:
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(
                f"[RES {req_id:06d}] stage={stage} route={label} storeId={store_id_v} navParam={nav_v} "
                f"startIndex={start_v} pageSize={page_v} status={status} ms={elapsed_ms} "
                f"bytes={len(body or b'')} invalid_json preview=\"{_preview_bytes(body)}\""
            )
        raise FetchError("invalid_json", status=status, proxy_label=label,
                         body_preview=(body or b"")[:200].decode("utf-8", "replace"))

    errs = data.get("errors") or []
    if errs:
        for e in errs:
            msg = (e.get("message") or "")
            ext_msg = (e.get("extensions", {}).get("message") or "")
            combined = f"{msg} {ext_msg}".lower()
            if "invalid start index range" in combined or "start index range should be" in combined:
                if logger.isEnabledFor(logging.DEBUG):
                    logger.debug(
                        f"[RES {req_id:06d}] stage={stage} route={label} storeId={store_id_v} navParam={nav_v} "
                        f"startIndex={start_v} pageSize={page_v} status={status} ms={elapsed_ms} "
                        f"bytes={len(body or b'')} gqlErrors={len(errs)} invalid_start_index_range=1"
                    )
                
                return None
        append_json_line(ERROR_LOG_FILE, {
            "navParam": nav_param,
            "startIndex": start_index,
            "status": status,
            "errors": errs
        })

    if logger.isEnabledFor(logging.DEBUG):
        total = extract_total_products(data)
        prods = extract_products(data)
        report_start = deep_get(data, "data.searchModel.searchReport.startIndex")
        report_page_size = deep_get(data, "data.searchModel.searchReport.pageSize")
        gql_preview = ""
        if errs:
            parts = []
            for e in errs[:2]:
                msg = (e.get("message") or "") or (e.get("extensions", {}).get("message") or "")
                if not msg:
                    msg = str(e)
                parts.append(re.sub(r"\s+", " ", msg).strip())
            gql_preview = " | ".join(parts)[:220]
        logger.debug(
            f"[RES {req_id:06d}] stage={stage} route={label} storeId={store_id_v} navParam={nav_v} "
            f"startIndex={start_v} pageSize={page_v} status={status} ms={elapsed_ms} bytes={len(body or b'')} "
            f"gqlErrors={len(errs)} products={len(prods)} total={total} reportStart={report_start} "
            f"reportPageSize={report_page_size}"
            + (f" gqlPreview=\"{gql_preview}\"" if gql_preview else "")
        )
        if DEBUG_PRETTY_IO:
            logger.debug(f"[RES {req_id:06d}] stage={stage} route={label} body=\n{_pretty_body_str(body or b'')}")

    return data

# ------------------------------------------------------------------------------
# ------------------------------ SCAN PIPELINE ---------------------------------
# ------------------------------------------------------------------------------

def classify_and_slim(store_id: str, navp: str, products: List[dict]) -> Tuple[List[dict], List[dict]]:
    results: List[dict] = []
    signals: List[dict] = []
    for prod in (products or []):
        item_type, _ = classify_item(prod)
        slim = slim_product(prod, store_id, navp, item_type)
        results.append(slim)
        if slim.get("signal") and slim.get("itemId"):
            sig = build_signal(slim)
            signals.append(sig)
            log_signal_found(sig)
    return results, signals


def compute_indices(total: Optional[int], page_size: int) -> List[int]:
    if total is None:
        return [0]
    if total <= 0:
        return [0]
    last = ((total - 1) // page_size) * page_size
    if last > MAX_START_INDEX:
        last = MAX_START_INDEX
    return list(range(0, last + 1, page_size))


async def scan_all(nav_params: List[str], store_id: str, multi_store_ids: List[str],
                   output_file: str, clearance_file: str, pool: ProxyPool):

    ensure_files_exist([output_file, clearance_file, ERROR_LOG_FILE])

    # Buffered writers + optional de-dup
    results_buf: List[dict] = []
    signals_all: List[dict] = []
    seen_item_ids: set = set() if DEDUP_RESULTS else None
    # Protect result buffer swaps/flushes from concurrent async tasks.
    results_buf_lock = threading.Lock()

    def flush_results():
        nonlocal results_buf
        # Swap the buffer under a lock so producers can keep appending to a fresh list.
        with results_buf_lock:
            if not results_buf:
                return
            batch = results_buf
            results_buf = []

        with _write_lock:
            with open(output_file, "a", encoding="utf-8") as fo:
                fo.write("\n".join(orjson.dumps(r).decode("utf-8") for r in batch) + "\n")
                fo.flush()

    # Periodic flusher so output files update even if the batch threshold isn't reached.
    stop_flusher = asyncio.Event()

    async def _flush_loop():
        while not stop_flusher.is_set():
            await asyncio.sleep(RESULTS_FLUSH_INTERVAL_SECS)
            flush_results()

    flusher_task = asyncio.create_task(_flush_loop())

    logger.debug(f"Headers (masked): {mask_headers_for_log(get_request_headers())}")

    # Phase A: first page for each nav param
    first_ok = 0
    first_fail = 0
    pages_scheduled = 0

    # Progress: nav params fully scanned (first page + all scheduled pages)
    total_nav_params = len(nav_params)
    nav_total_pages: Dict[str, int] = {}
    nav_done_pages: Dict[str, int] = {}
    nav_completed: set = set()
    completed_count = 0
    progress_lock = asyncio.Lock()

    last_rendered_done = -1

    def _render_progress(done: int, total: int, *, force: bool = False) -> None:
        nonlocal last_rendered_done
        if total <= 0:
            return
        if not force and done < total and done != 0 and (done - last_rendered_done) < PROGRESS_RENDER_EVERY:
            return
        last_rendered_done = done
        width = 30
        frac = max(0.0, min(1.0, float(done) / float(total)))
        filled = int(round(frac * width))
        bar = "#" * filled + "-" * (width - filled)
        pct = int(frac * 100)
        sys.stdout.write(f"\rScanned nav params: [{bar}] {done}/{total} ({pct}%)")
        sys.stdout.flush()

    async def _mark_page_done(navp: str) -> None:
        nonlocal completed_count
        async with progress_lock:
            if navp not in nav_total_pages:
                return
            nav_done_pages[navp] = nav_done_pages.get(navp, 0) + 1
            if navp not in nav_completed and nav_done_pages[navp] >= nav_total_pages[navp]:
                nav_completed.add(navp)
                completed_count += 1
                _render_progress(completed_count, total_nav_params)

    async def first_task(np: str):
        raw_np = (np or "").strip()
        navp = normalize_nav_for_scan(raw_np)
        try:
            data = await fetch_search_page_async(pool, store_id, navp, multi_store_ids, 0, PAGE_SIZE, stage="first")
            products = extract_products(data or {})
            total = extract_total_products(data or {})
            return raw_np, navp, products, total, None
        except Exception as e:
            return raw_np, navp, [], None, e

    first_tasks: List[asyncio.Task] = [asyncio.create_task(first_task(np)) for np in nav_params]

    # Initial progress line
    _render_progress(0, total_nav_params, force=True)

    logger.info(f"Scheduled {len(first_tasks)} first-page tasks")

    # Queue-based paging (prevents task explosion for large totals)
    page_q: asyncio.Queue = asyncio.Queue(maxsize=ASYNC_CONCURRENCY * 10)
    processed_pages = 0

    async def page_worker(worker_id: int):
        nonlocal processed_pages
        while True:
            item = await page_q.get()
            try:
                if item is None:
                    return
                np_local, start_local = item
                try:
                    data_local = await fetch_search_page_async(
                        pool, store_id, np_local, multi_store_ids, start_local, PAGE_SIZE, stage="page"
                    )
                    prods_local = extract_products(data_local or {})
                    res_l, sigs_l = classify_and_slim(store_id, np_local, prods_local)

                    if seen_item_ids is not None:
                        with results_buf_lock:
                            for r in res_l:
                                iid = r.get("itemId")
                                if iid and iid in seen_item_ids:
                                    continue
                                if iid:
                                    seen_item_ids.add(iid)
                                results_buf.append(r)
                    else:
                        with results_buf_lock:
                            results_buf.extend(res_l)

                    signals_all.extend(sigs_l)

                    if len(results_buf) >= RESULTS_BATCH_SIZE:
                        flush_results()

                except Exception as e:
                    entry = {"navParam": np_local, "startIndex": start_local, "error": str(e), "stage": "page"}
                    if isinstance(e, FetchError):
                        if e.status is not None:
                            entry["status"] = e.status
                        if e.proxy_label:
                            entry["proxy"] = e.proxy_label
                        if e.body_preview:
                            entry["bodyPreview"] = e.body_preview
                    append_json_line(ERROR_LOG_FILE, entry)
                finally:
                    processed_pages += 1
                    # Each page completion advances per-nav progress.
                    await _mark_page_done(np_local)
                    if processed_pages and processed_pages % 1000 == 0:
                        logger.info(f"Remaining pages processed: {processed_pages}")
            finally:
                page_q.task_done()

    workers_n = min(ASYNC_CONCURRENCY, 500)
    workers = [asyncio.create_task(page_worker(i)) for i in range(workers_n)]

    processed_params = 0
    for fut in asyncio.as_completed(first_tasks):
        raw_np, navp, first_products, total, err = await fut
        if err is not None:
            entry = {"navParam": navp, "rawNavParam": raw_np, "error": str(err), "stage": "first"}
            if isinstance(err, FetchError):
                if err.status is not None:
                    entry["status"] = err.status
                if err.proxy_label:
                    entry["proxy"] = err.proxy_label
                if err.body_preview:
                    entry["bodyPreview"] = err.body_preview
            append_json_line(ERROR_LOG_FILE, entry)
            first_fail += 1

            # Failed on first page => mark this nav param as completed for progress.
            async with progress_lock:
                nav_total_pages[navp] = 1
                nav_done_pages[navp] = 1
                if navp not in nav_completed:
                    nav_completed.add(navp)
                    completed_count += 1
                    _render_progress(completed_count, total_nav_params)
            continue
        first_ok += 1

        processed_params += 1
        if processed_params % 250 == 0:
            logger.info(f"First-page probes processed: {processed_params}/{len(nav_params)}")

        res, sigs = classify_and_slim(store_id, navp, first_products)

        if seen_item_ids is not None:
            with results_buf_lock:
                for r in res:
                    iid = r.get("itemId")
                    if iid and iid in seen_item_ids:
                        continue
                    if iid:
                        seen_item_ids.add(iid)
                    results_buf.append(r)
        else:
            with results_buf_lock:
                results_buf.extend(res)

        signals_all.extend(sigs)

        if len(results_buf) >= RESULTS_BATCH_SIZE:
            flush_results()

        indices = compute_indices(total, PAGE_SIZE)
        indices = [i for i in indices if i != 0]
        pages_scheduled += len(indices)

        # Initialize per-nav totals and count the first page as done.
        async with progress_lock:
            nav_total_pages[navp] = 1 + len(indices)
            nav_done_pages[navp] = 1
            if len(indices) == 0 and navp not in nav_completed:
                nav_completed.add(navp)
                completed_count += 1
                _render_progress(completed_count, total_nav_params)

        for start in indices:
            await page_q.put((navp, start))

    logger.info(f"First-page summary: ok={first_ok}, failed={first_fail}, pages-scheduled={pages_scheduled}")
    if first_ok == 0 and first_fail > 0:
        logger.error("All first-page attempts failed. Check ERROR_LOG_FILE and review proxy/header settings.")
        # Record it, because exit code 0 with an empty signals file is
        # indistinguishable from "this store genuinely has no clearance" -- and
        # /getdeals reports that to the user, and charges them a weekly quota
        # slot for it. See EXIT_ALL_BLOCKED.
        global SCAN_ALL_FIRST_PAGES_FAILED
        SCAN_ALL_FIRST_PAGES_FAILED = True

    logger.info("Waiting for remaining pages to finish...")
    await page_q.join()
    flush_results()

    # Stop workers
    for _ in workers:
        await page_q.put(None)
    await asyncio.gather(*workers)

    logger.info(f"Processed remaining pages: {processed_pages}")

    # Stop the periodic flusher and do a final flush.
    stop_flusher.set()
    try:
        await flusher_task
    except Exception:
        pass

    flush_results()

    # ---------------- Write signals file (pennies first, then clearances by % off desc) ----------------
    def _pct_off(sig: dict) -> float:
        c = sig.get("clearance") or {}
        try:
            return float(c.get("percentageOff") or 0)
        except Exception:
            return 0.0

    pennies = [s for s in signals_all if s.get("type") == "penny"]
    clearances = [s for s in signals_all if s.get("type") == "clearance"]
    clearances_sorted = sorted(clearances, key=_pct_off, reverse=True)

    minimal_lines = []
    seen = set()
    for s in itertools.chain(pennies, clearances_sorted):
        key = (str(s.get("itemId")), s.get("type"))
        if key in seen:
            continue
        seen.add(key)
        minimal_lines.append({"itemId": key[0], "type": key[1]})

    with _write_lock:
        with open(clearance_file, "w", encoding="utf-8") as fc:
            for obj in minimal_lines:
                fc.write(orjson.dumps(obj).decode("utf-8") + "\n")

    logger.info(f"Wrote {len(minimal_lines)} signals to {clearance_file} (penny={len(pennies)}, clearance={len(clearances_sorted)})")
    # Finish progress bar line
    _render_progress(total_nav_params, total_nav_params, force=True)
    sys.stdout.write("\n")
    sys.stdout.flush()

# ------------------------------------------------------------------------------
# ------------------------------ BROWSER MODE ----------------------------------
# ------------------------------------------------------------------------------

BROWSER_SEARCH_QUERY = """
query searchModel(
  $storefilter: StoreFilter = ALL
  $keyword: String
  $navParam: String
  $storeId: String
  $additionalSearchParams: AdditionalParams
  $startIndex: Int
  $pageSize: Int
) {
  searchModel(
    storefilter: $storefilter
    keyword: $keyword
    navParam: $navParam
    storeId: $storeId
    additionalSearchParams: $additionalSearchParams
  ) {
    searchReport { totalProducts pageSize startIndex }
    products(startIndex: $startIndex, pageSize: $pageSize) {
      itemId
      dataSources
      identifiers { itemId storeSkuNumber brandName canonicalUrl productLabel }
      media { images { url } }
      info { productDepartment }
      pricing(storeId: $storeId) {
        value
        original
        clearance { dollarOff percentageOff value }
      }
      fulfillment {
        anchorStoreStatusType
        fulfillmentOptions {
          services {
            locations {
              type locationId
              inventory { quantity isInStock isOutOfStock }
            }
          }
        }
      }
    }
  }
}
"""


def _add_resource_saving_args(config):
    """
    Add Chrome arguments to reduce memory and CPU usage.
    Works with nodriver Config or ChromeOptions.

    IMPORTANT: Most resource-saving args trigger Akamai bot detection (206 GenericError).
    Tested problematic args:
    - --disable-gpu: causes "Failed to fetch" errors
    - --disable-extensions: causes 206 (Akamai checks for extensions)
    - --disable-translate: causes 206
    - --disable-sync: causes 206
    - --disable-default-apps: causes 206
    - --blink-settings=imagesEnabled=false: likely causes 206
    - --renderer-process-limit=1: likely causes 206
    - --single-process: likely causes 206

    Only these minimal args are safe for Home Depot's Akamai protection:
    """
    # Minimal safe args that don't trigger bot detection.
    #
    # --no-sandbox is NOT in this list even though the browser needs it inside a
    # container: nodriver rejects it from add_argument ("please use one of the
    # attributes of the Config object to set it"), and the except-pass below
    # swallowed that rejection, so the flag was silently dropped and every
    # containerised run died with "Failed to connect to browser". It is set on
    # the Config instead -- see _nodriver_config.
    resource_args = [
        "--disable-dev-shm-usage",
    ]

    # Add all arguments to config. Some driver types reject some arguments; a
    # rejection here is not fatal, but it must not hide a setting the browser
    # genuinely needs, which is why the sandbox flag is no longer among them.
    for arg in resource_args:
        try:
            config.add_argument(arg)
        except Exception:
            logger.debug("browser arg %s not accepted by this driver", arg)

    return config


def _in_container() -> bool:
    """Docker sets this marker; it is the cheapest reliable signal."""
    return os.path.exists("/.dockerenv") or os.getenv("HD_IN_CONTAINER", "") == "1"


def _nodriver_config(nd):
    """
    Build a nodriver Config that can actually start where it is running.

    Two settings cannot be expressed as browser arguments:

    sandbox   -- Chrome's sandbox needs privileges a container does not grant by
                 default, so it has to be off there. Left ON everywhere else,
                 because the browser does execute homedepot.com's JavaScript and
                 the sandbox is a real boundary; disabling it wholesale to fix a
                 container would weaken the native runs that never needed it.

    headless  -- nodriver defaults to headed, which is correct: Akamai reads the
                 headless signal, and a headless UA announces itself as
                 HeadlessChrome. In a container there is no display, so the
                 image runs Xvfb and Chrome stays headed against a virtual one.
                 Only if DISPLAY is genuinely absent do we fall back to headless
                 and accept the weaker disguise.
    """
    kwargs = {}
    if _in_container() or os.getenv("BROWSER_NO_SANDBOX", "").strip() == "1":
        kwargs["sandbox"] = False
    if _in_container() and not os.getenv("DISPLAY", "").strip():
        logger.warning(
            "[browser] no DISPLAY in this container; falling back to headless, "
            "which is markedly easier for the gateway to detect. Run under Xvfb "
            "to keep the browser headed."
        )
        kwargs["headless"] = True
    return nd.Config(**kwargs)


def _start_local_proxy_forwarder(upstream_proxy: str, local_port: int = 0) -> Tuple[int, any]:
    """
    Start a local proxy server that forwards requests to an authenticated upstream proxy.
    This allows browsers that don't support authenticated proxies to use them.

    Args:
        upstream_proxy: The authenticated proxy URL (http://user:pass@host:port)
        local_port: Local port to listen on (0 = auto-select free port)

    Returns:
        Tuple of (local_port, process) - the port to connect to and the subprocess
    """
    # Get path to local_proxy_forwarder.py (in same directory as this script)
    script_dir = os.path.dirname(os.path.abspath(__file__))
    forwarder_script = os.path.join(script_dir, "local_proxy_forwarder.py")

    if not os.path.exists(forwarder_script):
        raise RuntimeError(f"local_proxy_forwarder.py not found at {forwarder_script}")

    # Start the forwarder subprocess
    cmd = [
        sys.executable, forwarder_script,
        "--port", str(local_port),
        "--upstream", upstream_proxy,
    ]

    # Metered residential bandwidth is a budget, and a budget you cannot read
    # while spending it is not a budget. Each forwarder tallies its own bytes
    # into this directory; the caller sums the files.
    usage_dir = os.getenv("PROXY_USAGE_DIR", "").strip()
    if usage_dir:
        try:
            os.makedirs(usage_dir, exist_ok=True)
            cmd += ["--usage-file", os.path.join(usage_dir, f"fwd-{uuid.uuid4().hex}.json")]
        except OSError:
            pass

    process = subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,  # We read stderr to get the READY message
    )

    # Wait for the READY message to get the actual port
    import select
    actual_port = local_port
    try:
        # Read until we get READY:PORT or timeout
        ready = select.select([process.stderr], [], [], 5.0)
        if ready[0]:
            line = process.stderr.readline().decode().strip()
            if line.startswith("READY:"):
                actual_port = int(line.split(":")[1])
    except:
        pass

    if actual_port <= 0:
        _stop_process(process)
        raise RuntimeError("local_proxy_forwarder failed to report a listening port")

    # Now redirect stderr to devnull
    # (we can't change the pipe, but subsequent reads will be ignored)

    return actual_port, process


def _close_process_streams(process: subprocess.Popen) -> None:
    for stream_name in ("stdout", "stderr", "stdin"):
        try:
            stream = getattr(process, stream_name, None)
            if stream:
                stream.close()
        except Exception:
            pass


def _stop_process(process: subprocess.Popen) -> None:
    try:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except Exception:
                process.kill()
                process.wait(timeout=2)
    except Exception:
        pass
    finally:
        _close_process_streams(process)


class LocalProxyManager:
    """Manages local proxy forwarders for authenticated upstream proxies."""

    def __init__(self):
        self.proxies: Dict[str, Tuple[int, any]] = {}  # upstream -> (local_port, process)
        self._lock = threading.Lock()

    def get_local_proxy(self, upstream_proxy: str) -> str:
        """Get or create a local proxy for the given upstream proxy.
        Returns the local proxy URL (http://127.0.0.1:port)
        """
        stale_process = None
        with self._lock:
            existing = self.proxies.get(upstream_proxy)
            if existing is not None:
                local_port, process = existing
                # Check if process is still running
                if process.poll() is None:
                    return f"http://127.0.0.1:{local_port}"
                # Process died, remove it and stop it outside the lock.
                del self.proxies[upstream_proxy]
                stale_process = process
        if stale_process is not None:
            _stop_process(stale_process)

        # Start new local proxy outside the lock so distinct proxies can bootstrap concurrently.
        local_port, process = _start_local_proxy_forwarder(upstream_proxy)

        with self._lock:
            existing = self.proxies.get(upstream_proxy)
            if existing is not None and existing[1].poll() is None:
                # Another thread won the race for this upstream proxy.
                _stop_process(process)
                return f"http://127.0.0.1:{existing[0]}"
            if existing is not None:
                _stop_process(existing[1])
            self.proxies[upstream_proxy] = (local_port, process)
            return f"http://127.0.0.1:{local_port}"

    def cleanup(self):
        """Stop all local proxy processes."""
        with self._lock:
            for _upstream, (_port, process) in self.proxies.items():
                _stop_process(process)
            self.proxies.clear()


# Global proxy manager instance
_proxy_manager: Optional[LocalProxyManager] = None


def _get_proxy_manager() -> LocalProxyManager:
    global _proxy_manager
    if _proxy_manager is None:
        _proxy_manager = LocalProxyManager()
    return _proxy_manager


def _create_proxy_auth_plugin(proxy_url: str) -> tuple:
    """
    Create a Chrome extension folder for proxy authentication (Manifest V2).
    Returns tuple of (extension_path, proxy_host_port) where:
    - extension_path: path to extension folder for auth handling
    - proxy_host_port: the host:port string for --proxy-server flag

    The extension ONLY handles authentication via onAuthRequired.
    The actual proxy routing is done via Chrome's --proxy-server flag.
    This is more reliable than using chrome.proxy.settings API.

    Proxy format: http://username:password@host:port
    """
    import tempfile
    from urllib.parse import urlparse

    parsed = urlparse(proxy_url)
    host = parsed.hostname
    port = parsed.port or 80
    username = parsed.username or ""
    password = parsed.password or ""

    # Return the host:port for --proxy-server flag
    proxy_host_port = f"{host}:{port}"

    manifest_json = """{
    "version": "1.0.0",
    "manifest_version": 2,
    "name": "Proxy Auth Helper",
    "permissions": [
        "webRequest",
        "webRequestBlocking",
        "<all_urls>"
    ],
    "background": {
        "scripts": ["background.js"],
        "persistent": true
    },
    "minimum_chrome_version": "22.0.0"
}"""

    # Only handle auth - proxy routing is via --proxy-server flag
    background_js = """
var proxyUsername = "%s";
var proxyPassword = "%s";

chrome.webRequest.onAuthRequired.addListener(
    function(details) {
        console.log("[Proxy Auth] Auth challenge received for:", details.url);
        return {
            authCredentials: {
                username: proxyUsername,
                password: proxyPassword
            }
        };
    },
    {urls: ["<all_urls>"]},
    ['blocking']
);

console.log("[Proxy Auth] Extension loaded and ready to handle authentication");
""" % (username, password)

    # Create extension folder
    tmp_dir = tempfile.mkdtemp(prefix="chrome_proxy_auth_")

    manifest_path = os.path.join(tmp_dir, "manifest.json")
    background_path = os.path.join(tmp_dir, "background.js")

    with open(manifest_path, 'w') as f:
        f.write(manifest_json)
    with open(background_path, 'w') as f:
        f.write(background_js)

    return tmp_dir, proxy_host_port


def _create_browser_for_stockcheck(
    headless: bool = False,
    minimized: bool = True,
    proxy: str = None,
    prefer_nodriver: bool = True,
):
    """Create browser for stockcheck navparam scanning.

    Uses nodriver with authenticated proxy support via Chrome extension.
    Falls back to undetected-chromedriver if nodriver not available.

    Returns: tuple of (driver_type, driver_or_config)
        - ("nodriver", config) - caller must use async start
        - ("uc", driver) - synchronous driver ready to use
        - ("selenium", driver) - synchronous driver ready to use
    """
    proxy_plugin_path = None

    if prefer_nodriver:
        # Try nodriver first (better authenticated proxy support)
        try:
            import nodriver as nd  # noqa: F401  -- availability probe, not a use
            from nodriver import Config

            config = Config()

            # Add resource-saving arguments
            _add_resource_saving_args(config)

            # Handle proxy
            if proxy:
                if '@' in proxy:
                    # Authenticated proxy - create extension
                    proxy_plugin_path = _create_proxy_auth_plugin(proxy)
                    config.add_extension(proxy_plugin_path)
                    logger.debug(f"[nodriver] Created proxy auth plugin: {proxy_plugin_path}")
                else:
                    # Non-authenticated proxy
                    config.add_argument(f"--proxy-server={proxy}")

            config._proxy_plugin_path = proxy_plugin_path
            return ("nodriver", config)

        except ImportError:
            logger.debug("[browser] nodriver not available, trying undetected-chromedriver")

    uc_startup_error = None

    # Fall back to undetected-chromedriver
    try:
        import undetected_chromedriver as uc

        options = uc.ChromeOptions()
        if headless:
            options.add_argument("--headless=new")

        # Add resource-saving arguments
        _add_resource_saving_args(options)

        # Ensure window size is set (may be overridden by resource args)
        options.add_argument("--window-size=1920,1080")

        # Handle proxy - only non-auth supported with uc
        if proxy and '@' not in proxy:
            options.add_argument(f"--proxy-server={proxy}")
        elif proxy and '@' in proxy:
            logger.warning("[uc] Cannot use authenticated proxy, install nodriver for auth proxy support")

        # uc can be noisy on stdout/stderr; suppress during startup
        with open(os.devnull, "w") as devnull:
            with contextlib.redirect_stdout(devnull), contextlib.redirect_stderr(devnull):
                chrome_ver = _get_uc_version_main()
                with _uc_startup_lock():
                    driver = uc.Chrome(options=options, headless=headless, version_main=chrome_ver)
        driver._proxy_plugin_path = None

        if minimized and not headless:
            try:
                driver.minimize_window()
            except:
                pass

        return ("uc", driver)

    except ImportError:
        pass
    except Exception as exc:
        uc_startup_error = exc
        logger.warning("[uc] Startup failed, falling back to selenium: %s", exc)

    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options

    options = Options()
    if headless:
        options.add_argument("--headless=new")

    # Add resource-saving arguments
    _add_resource_saving_args(options)

    # Ensure window size is set
    options.add_argument("--window-size=1920,1080")
    # Only override the User-Agent when we can make it match the binary that is
    # actually running. A launched Chrome produces its own TLS handshake, so
    # claiming a different version here recreates the exact mismatch that made
    # the API return 206. No override is the safe default: an untouched browser
    # is self-consistent by construction.
    _local_ua = browser_identity.local_chrome_user_agent()
    if _local_ua:
        options.add_argument(f"--user-agent={_local_ua}")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option("useAutomationExtension", False)
    options.add_argument("--disable-blink-features=AutomationControlled")

    if proxy and '@' not in proxy:
        options.add_argument(f"--proxy-server={proxy}")

    try:
        driver = webdriver.Chrome(options=options)
    except Exception as exc:
        if uc_startup_error is not None:
            raise RuntimeError(
                "Browser startup failed via both undetected-chromedriver and selenium. "
                f"uc_error={uc_startup_error}; selenium_error={exc}"
            ) from exc
        raise
    driver._proxy_plugin_path = None

    if minimized and not headless:
        try:
            driver.minimize_window()
        except:
            pass

    return ("selenium", driver)


def _make_browser_search_request(driver, store_id: str, nav_param: str, multi_store_ids: List[str],
                                  start_index: int, page_size: int, debug_callback=None) -> dict:
    """Make searchModel request from within the browser."""
    nav_param = normalize_nav_for_scan(nav_param)
    payload = {
        "operationName": "searchModel",
        "variables": {
            "storeId": store_id,
            "navParam": nav_param,
            "storefilter": STORE_FILTER,
            "keyword": None,
            "additionalSearchParams": {"multiStoreIds": multi_store_ids if multi_store_ids else [store_id]},
            "startIndex": start_index,
            "pageSize": page_size,
        },
        "query": BROWSER_SEARCH_QUERY,
    }

    if debug_callback:
        debug_callback(f"[browser] REQUEST navParam={nav_param} startIndex={start_index} pageSize={page_size}")

    js_code = f"""
    return await (async () => {{
        const payload = {json.dumps(payload)};

        try {{
            const response = await fetch('https://www.homedepot.com/federation-gateway/graphql?opname=searchModel', {{
                method: 'POST',
                headers: {{
                    'accept': '*/*',
                    'content-type': 'application/json',
                    'x-experience-name': 'general-merchandise',
                }},
                body: JSON.stringify(payload),
                credentials: 'include'
            }});
            const data = await response.json();
            return {{
                status: response.status,
                ok: response.ok,
                data: data
            }};
        }} catch (error) {{
            return {{
                status: 0,
                ok: false,
                error: error.toString()
            }};
        }}
    }})();
    """

    result = driver.execute_script(js_code)

    if debug_callback:
        status = result.get('status', 0)
        debug_callback(f"[browser] RESPONSE navParam={nav_param} status={status}")

    return result


def _make_browser_batch_search_request(driver, store_id: str, multi_store_ids: List[str],
                                        requests_data: List[dict], debug_callback=None) -> List[dict]:
    """
    Make batch searchModel requests from within the browser using Promise.all.

    requests_data is a list of dicts with: navParam, startIndex, pageSize
    """
    payloads = []
    for req in requests_data:
        navp = normalize_nav_for_scan(req["navParam"])
        payloads.append({
            "navParam": navp,
            "startIndex": req["startIndex"],
            "pageSize": req["pageSize"],
            "payload": {
                "operationName": "searchModel",
                "variables": {
                    "storeId": store_id,
                    "navParam": navp,
                    "storefilter": STORE_FILTER,
                    "keyword": None,
                    "additionalSearchParams": {"multiStoreIds": multi_store_ids if multi_store_ids else [store_id]},
                    "startIndex": req["startIndex"],
                    "pageSize": req["pageSize"],
                },
                "query": BROWSER_SEARCH_QUERY,
            }
        })

    if debug_callback:
        debug_callback(f"[browser] BATCH REQUEST: {len(payloads)} searches")

    js_code = f"""
    return await (async () => {{
        const payloads = {json.dumps(payloads)};

        const fetchSearch = async (item) => {{
            try {{
                const response = await fetch('https://www.homedepot.com/federation-gateway/graphql?opname=searchModel', {{
                    method: 'POST',
                    headers: {{
                        'accept': '*/*',
                        'content-type': 'application/json',
                        'x-experience-name': 'general-merchandise',
                    }},
                    body: JSON.stringify(item.payload),
                    credentials: 'include'
                }});
                const data = await response.json();
                return {{
                    navParam: item.navParam,
                    startIndex: item.startIndex,
                    pageSize: item.pageSize,
                    status: response.status,
                    ok: response.ok,
                    data: data
                }};
            }} catch (error) {{
                return {{
                    navParam: item.navParam,
                    startIndex: item.startIndex,
                    pageSize: item.pageSize,
                    status: 0,
                    ok: false,
                    error: error.toString()
                }};
            }}
        }};

        const promises = payloads.map(item => fetchSearch(item));
        return await Promise.all(promises);
    }})();
    """

    results = driver.execute_script(js_code)

    if debug_callback:
        success_count = sum(1 for r in results if r.get('ok'))
        debug_callback(f"[browser] BATCH RESPONSE: {success_count}/{len(results)} succeeded")
        # Log failures for debugging
        for r in results:
            if not r.get('ok'):
                nav = r.get('navParam', '?')
                status = r.get('status', 0)
                err = r.get('error', 'unknown')
                debug_callback(f"[browser] FAILED: navParam={nav} status={status} error={err}")

    return results


async def _nodriver_make_batch_request(browser, tab, store_id: str, multi_store_ids: List[str],
                                        requests_data: List[dict], debug_callback=None) -> List[dict]:
    """
    Make batch searchModel requests using nodriver (async).
    """
    payloads = []
    for req in requests_data:
        navp = normalize_nav_for_scan(req["navParam"])
        payloads.append({
            "navParam": navp,
            "startIndex": req["startIndex"],
            "pageSize": req["pageSize"],
            "payload": {
                "operationName": "searchModel",
                "variables": {
                    "storeId": store_id,
                    "navParam": navp,
                    "storefilter": STORE_FILTER,
                    "keyword": None,
                    "additionalSearchParams": {"multiStoreIds": multi_store_ids if multi_store_ids else [store_id]},
                    "startIndex": req["startIndex"],
                    "pageSize": req["pageSize"],
                },
                "query": BROWSER_SEARCH_QUERY,
            }
        })

    if debug_callback:
        debug_callback(f"[nodriver] BATCH REQUEST: {len(payloads)} searches")
        # Log full request payload for first item
        if payloads:
            first_payload = payloads[0]
            debug_callback(f"[nodriver] SAMPLE REQUEST payload:\n{json.dumps(first_payload['payload'], indent=2)}")

    js_code = f"""
    (async () => {{
        const payloads = {json.dumps(payloads)};
        const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

        const fetchSearch = async (item, index) => {{
            const requestBody = JSON.stringify(item.payload);
            console.log('[BROWSER REQUEST ' + index + '] navParam=' + item.navParam + ' payload=' + requestBody.substring(0, 500));

            try {{
                const response = await fetch('https://www.homedepot.com/federation-gateway/graphql?opname=searchModel', {{
                    method: 'POST',
                    headers: {{
                        'accept': '*/*',
                        'content-type': 'application/json',
                        'x-experience-name': 'general-merchandise',
                    }},
                    body: requestBody,
                    credentials: 'include'
                }});

                const responseText = await response.text();
                console.log('[BROWSER RESPONSE ' + index + '] navParam=' + item.navParam + ' status=' + response.status + ' body=' + responseText.substring(0, 1000));

                let data;
                try {{
                    data = JSON.parse(responseText);
                }} catch (e) {{
                    console.log('[BROWSER PARSE ERROR ' + index + '] ' + e.toString());
                    data = {{ parseError: e.toString(), rawText: responseText.substring(0, 500) }};
                }}

                return {{
                    navParam: item.navParam,
                    startIndex: item.startIndex,
                    pageSize: item.pageSize,
                    status: response.status,
                    ok: response.ok,
                    data: data,
                    responsePreview: responseText.substring(0, 500)
                }};
            }} catch (error) {{
                console.log('[BROWSER ERROR ' + index + '] navParam=' + item.navParam + ' error=' + error.toString());
                return {{
                    navParam: item.navParam,
                    startIndex: item.startIndex,
                    pageSize: item.pageSize,
                    status: 0,
                    ok: false,
                    error: error.toString()
                }};
            }}
        }};

        // Send requests in mini-batches with 500ms delay between batches
        const MINI_BATCH_SIZE = 10;
        const MINI_BATCH_DELAY_MS = 500;
        const results = [];

        for (let i = 0; i < payloads.length; i += MINI_BATCH_SIZE) {{
            const batch = payloads.slice(i, i + MINI_BATCH_SIZE);
            const batchPromises = batch.map((item, idx) => fetchSearch(item, i + idx));
            const batchResults = await Promise.all(batchPromises);
            results.push(...batchResults);

            // Delay between mini-batches (but not after the last one)
            if (i + MINI_BATCH_SIZE < payloads.length) {{
                await delay(MINI_BATCH_DELAY_MS);
            }}
        }}
        return results;
    }})();
    """

    # nodriver uses evaluate for async JS - must set await_promise=True for async code
    result_obj = await tab.evaluate(js_code, await_promise=True, return_by_value=True)

    # Log raw result type for debugging
    if debug_callback:
        debug_callback(f"[nodriver] RAW RESULT type={type(result_obj).__name__}")
        if hasattr(result_obj, '__dict__'):
            debug_callback(f"[nodriver] RAW RESULT attrs={list(result_obj.__dict__.keys())}")
        if hasattr(result_obj, 'deep_serialized_value'):
            dsv = result_obj.deep_serialized_value
            debug_callback(f"[nodriver] deep_serialized_value type={type(dsv).__name__}")
            if hasattr(dsv, 'value'):
                debug_callback(f"[nodriver] dsv.value type={type(dsv.value).__name__}, len={len(dsv.value) if isinstance(dsv.value, list) else 'N/A'}")
                if isinstance(dsv.value, list) and len(dsv.value) > 0:
                    first_item = dsv.value[0]
                    debug_callback(f"[nodriver] dsv.value[0] type={type(first_item).__name__}")
                    if isinstance(first_item, dict):
                        debug_callback(f"[nodriver] dsv.value[0] keys={list(first_item.keys())}")

    # Extract actual data from RemoteObject if needed
    results = None

    def _extract_deep_value(obj, depth=0):
        """
        Recursively extract values from nodriver's deep_serialized_value structure.

        nodriver returns data in a special format:
        - Objects are lists of [key, {type: ..., value: ...}] pairs
        - Arrays are lists of {type: ..., value: ...} items
        - Primitives are {type: 'string'/'number'/etc, value: actual_value}
        """
        if depth > 100:  # Prevent infinite recursion
            return obj
        if obj is None:
            return None
        if isinstance(obj, (str, int, float, bool)):
            return obj

        # Handle DeepSerializedValue objects
        if hasattr(obj, 'type_') and hasattr(obj, 'value'):
            return _extract_deep_value(obj.value, depth+1)
        if hasattr(obj, 'value') and not isinstance(obj, dict):
            return _extract_deep_value(obj.value, depth+1)

        if isinstance(obj, dict):
            # If it has 'type' and 'value' keys, it's a serialized wrapper
            if 'type' in obj and 'value' in obj:
                return _extract_deep_value(obj['value'], depth+1)
            # Otherwise it's a regular dict, recurse into values
            return {k: _extract_deep_value(v, depth+1) for k, v in obj.items()}

        if isinstance(obj, list):
            # Check if this is a list of [key, value] pairs (object representation)
            # nodriver represents objects as: [['key1', {type: ..., value: ...}], ['key2', ...]]
            if len(obj) > 0:
                first = obj[0]
                # Check if it looks like a key-value pair list
                if isinstance(first, list) and len(first) == 2 and isinstance(first[0], str):
                    # This is an object represented as list of [key, value] pairs
                    result_dict = {}
                    for item in obj:
                        if isinstance(item, list) and len(item) == 2:
                            key, val = item
                            result_dict[key] = _extract_deep_value(val, depth+1)
                    return result_dict
            # Regular array
            return [_extract_deep_value(item, depth+1) for item in obj]

        return obj

    if isinstance(result_obj, list):
        results = _extract_deep_value(result_obj)
        if debug_callback:
            debug_callback(f"[nodriver] EXTRACTED from list, result type={type(results).__name__}")
    elif isinstance(result_obj, dict):
        results = _extract_deep_value(result_obj)
        if debug_callback:
            debug_callback(f"[nodriver] EXTRACTED from dict, result type={type(results).__name__}")
    elif hasattr(result_obj, 'value') and result_obj.value is not None:
        results = _extract_deep_value(result_obj.value)
        if debug_callback:
            debug_callback(f"[nodriver] EXTRACTED from .value, type={type(results).__name__}")
    elif hasattr(result_obj, 'deep_serialized_value') and result_obj.deep_serialized_value is not None:
        dsv = result_obj.deep_serialized_value
        results = _extract_deep_value(dsv)
        if debug_callback:
            debug_callback(f"[nodriver] EXTRACTED from deep_serialized_value, type={type(results).__name__}")

    # Ensure results is a list
    if results is not None and not isinstance(results, list):
        if debug_callback:
            debug_callback(f"[nodriver] WARNING: results is not a list, got {type(results).__name__}")
        results = None

    if debug_callback:
        if results and isinstance(results, list):
            success_count = sum(1 for r in results if isinstance(r, dict) and r.get('ok'))
            debug_callback(f"[nodriver] BATCH RESPONSE: {success_count}/{len(results)} succeeded")
            # Log details of each result
            for i, r in enumerate(results):
                if isinstance(r, dict):
                    nav = r.get('navParam', '?')
                    status = r.get('status', '?')
                    ok = r.get('ok', False)
                    preview = r.get('responsePreview', '')[:300]
                    data = r.get('data', {})
                    debug_callback(f"[nodriver]   [{i}] navParam={nav} status={status} ok={ok}")
                    debug_callback(f"[nodriver]   [{i}] RESPONSE PREVIEW: {preview}")
                    if isinstance(data, dict):
                        data_keys = list(data.keys())[:10]
                        debug_callback(f"[nodriver]   [{i}] data keys: {data_keys}")
                        products = data.get('data', {}).get('searchModel', {}).get('products', [])
                        total = data.get('data', {}).get('searchModel', {}).get('searchReport', {}).get('totalProducts')
                        debug_callback(f"[nodriver]   [{i}] total={total} products={len(products) if isinstance(products, list) else 'N/A'}")
                    else:
                        debug_callback(f"[nodriver]   [{i}] data_type={type(data).__name__}")
                else:
                    debug_callback(f"[nodriver]   [{i}] NOT A DICT: type={type(r).__name__} value={str(r)[:200]}")
        else:
            debug_callback(f"[nodriver] BATCH RESPONSE: could not extract results, type={type(result_obj).__name__}")

    return results if isinstance(results, list) else []


async def _nodriver_worker_scan(
    worker_id: int,
    store_id: str,
    multi_store_ids: List[str],
    nav_params: List[str],
    proxy: str,
    minimized: bool,
    batch_size: int,
    debug_callback,
    output_file: str = None,
    clearance_file: str = None,
    file_lock: asyncio.Lock = None,
    block_tracker: "BrowserBlockTracker" = None,
    deep_tracker: "DeepPageTracker" = None,
) -> Tuple[List[dict], List[dict]]:
    """
    Async browser worker for scanning navparams using nodriver.
    Writes results incrementally to files if output_file/clearance_file provided.
    Uses file_lock for safe concurrent file writes when multiple workers are running.
    Returns (results, signals) lists.
    """
    import nodriver as nd

    all_results = []
    all_signals = []
    browser = None
    proxy_plugin_path = None
    total_products_written = 0
    total_signals_written = 0

    def _convert_nodriver_format(obj, depth=0):
        """
        Convert nodriver's serialized format to normal Python dicts/lists.

        nodriver serializes data as:
        - Primitives: {'type': 'string'/'number'/'boolean', 'value': actual_value}
        - Objects: {'type': 'object', 'value': [['key1', wrapped_val], ['key2', wrapped_val], ...]}
        - Arrays: {'type': 'array', 'value': [wrapped_item1, wrapped_item2, ...]}
        - Or sometimes objects as: [['key1', wrapped_val], ['key2', wrapped_val], ...]
        """
        if depth > 100:
            return obj
        if obj is None:
            return None
        if isinstance(obj, (str, int, float, bool)):
            return obj

        if isinstance(obj, dict):
            # Check if this is a nodriver wrapper: {'type': ..., 'value': ...}
            if 'type' in obj and 'value' in obj:
                obj_type = obj.get('type')
                inner_value = obj.get('value')

                # Unwrap and recurse
                if obj_type in ('string', 'number', 'boolean', 'bigint'):
                    return inner_value  # primitive, return as-is
                elif obj_type == 'object':
                    # Object - inner_value should be list of [key, val] pairs
                    return _convert_nodriver_format(inner_value, depth+1)
                elif obj_type == 'array':
                    # Array - inner_value should be list of wrapped items
                    return _convert_nodriver_format(inner_value, depth+1)
                else:
                    # Unknown type, try to convert anyway
                    return _convert_nodriver_format(inner_value, depth+1)

            # Handle empty collection markers: {"type": "null"}, {"type": "array"}, {"type": "object"}
            # These appear when there's no 'value' field - just a type marker
            if len(obj) == 1 and 'type' in obj:
                type_val = obj.get('type')
                if type_val == 'array':
                    return []
                elif type_val == 'object':
                    return {}
                elif type_val == 'null':
                    return None

            # Regular dict, recurse into values
            return {k: _convert_nodriver_format(v, depth+1) for k, v in obj.items()}

        if isinstance(obj, list):
            if len(obj) > 0:
                first = obj[0]
                # Check if this is a list of [key, value] pairs (object representation)
                if isinstance(first, list) and len(first) == 2 and isinstance(first[0], str):
                    result_dict = {}
                    for item in obj:
                        if isinstance(item, list) and len(item) == 2:
                            key, val = item
                            result_dict[key] = _convert_nodriver_format(val, depth+1)
                    return result_dict
            # Regular array - convert each item
            return [_convert_nodriver_format(item, depth+1) for item in obj]

        return obj

    async def _write_results_incremental(res_list, sig_list):
        """Write results to file incrementally with file locking for safe concurrent writes."""
        nonlocal total_products_written, total_signals_written
        if output_file and res_list:
            # Build all lines first, then write atomically
            lines = [orjson.dumps(r).decode("utf-8") + "\n" for r in res_list]
            content = "".join(lines)
            if file_lock:
                async with file_lock:
                    with open(output_file, "a", encoding="utf-8") as f:
                        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                        try:
                            f.write(content)
                        finally:
                            fcntl.flock(f.fileno(), fcntl.LOCK_UN)
            else:
                with open(output_file, "a", encoding="utf-8") as f:
                    f.write(content)
            total_products_written += len(res_list)
        # Log signals as they're found (but don't write to file yet)
        if sig_list:
            total_signals_written += len(sig_list)
            for s in sig_list:
                log_signal_found(s)

    async def _write_signals_sorted():
        """Write sorted signals to clearance file: penny items first, then clearance by % off."""
        if not clearance_file or not all_signals:
            return 0, 0

        # Filter: only penny and clearance items with valid data
        penny_items = []
        clearance_items = []

        for s in all_signals:
            sig_type = s.get("type")
            if sig_type == "penny":
                penny_items.append(s)
            elif sig_type == "clearance":
                # Only include clearance items with VALID clearance pricing
                # Must have actual pricing data (dollarOff, percentageOff, or value)
                # Reject items with clearance: {"type": "null"} or empty clearance
                clearance_data = s.get("clearance")
                if clearance_data and isinstance(clearance_data, dict):
                    # Check for actual clearance values
                    has_dollar_off = clearance_data.get("dollarOff") is not None
                    has_pct_off = clearance_data.get("percentageOff") is not None
                    has_value = clearance_data.get("value") is not None
                    # Reject if type is "null" or no actual values
                    is_null_type = clearance_data.get("type") == "null"
                    if not is_null_type and (has_dollar_off or has_pct_off or has_value):
                        clearance_items.append(s)

        # Sort clearance items by discount percentage (highest first)
        def get_discount_pct(sig):
            try:
                c = sig.get("clearance") or {}
                return float(c.get("percentageOff") or 0)
            except:
                pass
            return 0

        clearance_items.sort(key=get_discount_pct, reverse=True)

        # Build all lines first, then write atomically
        lines = []
        seen = set()
        for s in penny_items:
            key = (str(s.get("itemId")), s.get("type"))
            if key in seen:
                continue
            seen.add(key)
            lines.append(orjson.dumps({"itemId": key[0], "type": key[1]}).decode("utf-8") + "\n")
        for s in clearance_items:
            key = (str(s.get("itemId")), s.get("type"))
            if key in seen:
                continue
            seen.add(key)
            lines.append(orjson.dumps({"itemId": key[0], "type": key[1]}).decode("utf-8") + "\n")

        content = "".join(lines)
        if file_lock:
            async with file_lock:
                with open(clearance_file, "a", encoding="utf-8") as f:
                    fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                    try:
                        f.write(content)
                    finally:
                        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        else:
            with open(clearance_file, "a", encoding="utf-8") as f:
                f.write(content)

        return len(penny_items), len(clearance_items)

    local_proxy_url = None

    async def _start_nodriver_with_fallback(cfg):
        """
        Start nodriver and retry with explicit no_sandbox when Chrome connect fails.
        Some prod environments require nodriver's no_sandbox flag even if
        --no-sandbox is already in Chrome args.
        """
        try:
            return await nd.start(config=cfg)
        except Exception as first_exc:
            msg = str(first_exc).lower()
            needs_no_sandbox = (
                "failed to connect to browser" in msg
                or "running as root" in msg
                or "no_sandbox" in msg
            )
            if not needs_no_sandbox:
                raise
            if debug_callback:
                debug_callback(f"[nodriver-{worker_id}] Retrying startup with no_sandbox=True")
            try:
                return await nd.start(config=cfg, no_sandbox=True)
            except TypeError as exc:
                # Older nodriver versions may not support the no_sandbox kwarg.
                # Surface the original startup failure, chained to this one so
                # the version mismatch is still visible in the traceback.
                raise first_exc from exc

    try:
        if debug_callback:
            debug_callback(f"[nodriver-{worker_id}] Starting browser, proxy={proxy or 'DIRECT'}, navparams={len(nav_params)}")

        # Build config with resource-saving arguments
        config = _nodriver_config(nd)

        # Add resource-saving arguments to minimize CPU/RAM usage
        _add_resource_saving_args(config)

        if proxy:
            if '@' in proxy:
                # Authenticated proxy - use local proxy forwarder
                proxy_manager = _get_proxy_manager()
                local_proxy_url = proxy_manager.get_local_proxy(proxy)
                if debug_callback:
                    debug_callback(f"[nodriver-{worker_id}] Using local proxy forwarder: {local_proxy_url} -> {proxy}")
                # Extract just host:port from the local proxy URL
                from urllib.parse import urlparse
                parsed_local = urlparse(local_proxy_url)
                local_proxy_server = f"{parsed_local.hostname}:{parsed_local.port}"
                config.add_argument(f"--proxy-server={local_proxy_server}")
            else:
                config.add_argument(f"--proxy-server={proxy}")
                if debug_callback:
                    debug_callback(f"[nodriver-{worker_id}] Using non-auth proxy: {proxy}")

        # Log the browser args that will be used
        if debug_callback:
            browser_args = config()
            debug_callback(f"[nodriver-{worker_id}] Browser args: {[a for a in browser_args if 'proxy' in a.lower() or 'extension' in a.lower()]}")

        # Start browser
        browser = await _start_nodriver_with_fallback(config)

        # Get main tab
        tab = browser.main_tab

        # Check current IP before visiting Home Depot
        try:
            await tab.get("https://api.ipify.org?format=json")
            await asyncio.sleep(2)
            ip_result = await tab.evaluate("document.body.innerText", await_promise=False)
            print(f"[nodriver-{worker_id}] IP {ip_result}")
            if debug_callback:
                debug_callback(f"[nodriver-{worker_id}] Current IP: {ip_result}")
        except Exception as ip_err:
            if debug_callback:
                debug_callback(f"[nodriver-{worker_id}] Could not check IP: {ip_err}")

        # Warmup - navigate to Home Depot
        if debug_callback:
            debug_callback(f"[nodriver-{worker_id}] Loading homedepot.com for warmup...")
        await tab.get("https://www.homedepot.com")
        await asyncio.sleep(4)  # Give time for page to fully load

        # Phase 1: First page of each navparam to get totals
        first_page_requests = []
        for navp in nav_params:
            norm_nav = navp if navp.startswith("N-") else f"N-{navp}"
            first_page_requests.append({
                "navParam": norm_nav,
                "startIndex": 0,
                "pageSize": PAGE_SIZE,
            })

        # Process first pages in batches
        nav_totals = {}

        for i in range(0, len(first_page_requests), batch_size):
            batch = first_page_requests[i:i+batch_size]
            if debug_callback:
                debug_callback(f"[nodriver-{worker_id}] First-page batch {i//batch_size + 1}: {len(batch)} navparams (products={total_products_written}, signals={total_signals_written})")

            try:
                results = await _nodriver_make_batch_request(
                    browser, tab, store_id, multi_store_ids, batch, debug_callback
                )

                if debug_callback:
                    debug_callback(f"[nodriver-{worker_id}] Got {len(results)} results from batch request")

                # Process results immediately
                for idx, result in enumerate(results):
                    if debug_callback:
                        debug_callback(f"[nodriver-{worker_id}] Processing result[{idx}]: type={type(result).__name__}")

                    if not isinstance(result, dict):
                        if debug_callback:
                            debug_callback(f"[nodriver-{worker_id}] SKIP result[{idx}]: not a dict, got {type(result).__name__}")
                        continue

                    nav_param = result.get("navParam")
                    ok = result.get("ok")
                    status = result.get("status")

                    if debug_callback:
                        debug_callback(f"[nodriver-{worker_id}] result[{idx}]: navParam={nav_param} ok={ok} status={status}")

                    if block_tracker is not None:
                        block_tracker.record(bool(ok), status)

                    if not ok:
                        # A rejected page is not an empty category. Skipping it
                        # silently is what let a fully-blocked run finish with
                        # zero products and look like a real answer.
                        if debug_callback:
                            debug_callback(f"[nodriver-{worker_id}] First page FAILED for {nav_param}, status={status}")
                        if block_tracker is not None:
                            block_tracker.check_abort()
                        continue

                    data = result.get("data", {})

                    # ALWAYS convert - the nested content may still be in nodriver format
                    data = _convert_nodriver_format(data)

                    if debug_callback:
                        debug_callback(f"[nodriver-{worker_id}] result[{idx}] data type={type(data).__name__}")
                        if isinstance(data, dict):
                            debug_callback(f"[nodriver-{worker_id}] result[{idx}] data keys={list(data.keys())[:5]}")

                    products = extract_products(data)
                    total = extract_total_products(data)

                    if debug_callback and products:
                        # Log first product to see its structure
                        first_prod = products[0] if products else None
                        if first_prod:
                            debug_callback(f"[nodriver-{worker_id}] First product type={type(first_prod).__name__}")
                            if isinstance(first_prod, dict):
                                debug_callback(f"[nodriver-{worker_id}] First product keys={list(first_prod.keys())[:10]}")
                                # Check fulfillment structure
                                ful = first_prod.get("fulfillment", {})
                                debug_callback(f"[nodriver-{worker_id}] fulfillment type={type(ful).__name__}")
                                if isinstance(ful, dict):
                                    opts = ful.get("fulfillmentOptions", [])
                                    debug_callback(f"[nodriver-{worker_id}] fulfillmentOptions type={type(opts).__name__} len={len(opts) if isinstance(opts, list) else 'N/A'}")
                                    if opts and isinstance(opts, list) and len(opts) > 0:
                                        first_opt = opts[0]
                                        debug_callback(f"[nodriver-{worker_id}] first opt type={type(first_opt).__name__}")
                                        if isinstance(first_opt, dict):
                                            svcs = first_opt.get("services", [])
                                            debug_callback(f"[nodriver-{worker_id}] services type={type(svcs).__name__}")
                                            if svcs and isinstance(svcs, list) and len(svcs) > 0:
                                                first_svc = svcs[0]
                                                debug_callback(f"[nodriver-{worker_id}] first svc type={type(first_svc).__name__} value={str(first_svc)[:200]}")
                            else:
                                debug_callback(f"[nodriver-{worker_id}] First product (NOT DICT): {str(first_prod)[:200]}")
                    nav_totals[nav_param] = total

                    if debug_callback:
                        debug_callback(f"[nodriver-{worker_id}] EXTRACTED navParam={nav_param} total={total} products={len(products)}")

                    res, sigs = classify_and_slim(store_id, nav_param, products)

                    if debug_callback:
                        debug_callback(f"[nodriver-{worker_id}] CLASSIFIED navParam={nav_param} results={len(res)} signals={len(sigs)}")

                    all_results.extend(res)
                    all_signals.extend(sigs)

                    # Write ALL results incrementally (not just signals)
                    await _write_results_incremental(res, sigs)

            except Exception as e:
                err_str = str(e)
                if "Execution context was destroyed" in err_str or "context" in err_str.lower():
                    # Page context lost - try to recover
                    if debug_callback:
                        debug_callback(f"[nodriver-{worker_id}] Context destroyed, refreshing page...")
                    try:
                        await tab.get("https://www.homedepot.com")
                        await asyncio.sleep(3)
                    except Exception as refresh_e:
                        if debug_callback:
                            debug_callback(f"[nodriver-{worker_id}] Page refresh failed: {refresh_e}")
                else:
                    if debug_callback:
                        debug_callback(f"[nodriver-{worker_id}] First-page batch error: {e}")
                continue

            await asyncio.sleep(0.5)  # 0.5s delay between batches

        # Phase 2: Remaining pages
        #
        # This is where the clearance is. A page dropped here used to hit
        # `continue` with a debug-level log, so a run that lost half its
        # pagination still finished "successfully" and simply reported fewer
        # deals than the store actually had. Losses are now re-requested, and
        # whatever is still missing at the end is counted rather than swallowed.
        remaining_requests = []
        for nav_param, total in nav_totals.items():
            if total is None or total <= PAGE_SIZE:
                continue
            indices = compute_indices(total, PAGE_SIZE)
            for start_idx in indices:
                if start_idx == 0:
                    continue
                remaining_requests.append({
                    "navParam": nav_param,
                    "startIndex": start_idx,
                    "pageSize": PAGE_SIZE,
                })

        if deep_tracker is not None:
            deep_tracker.add_requested(len(remaining_requests))

        if debug_callback:
            debug_callback(f"[nodriver-{worker_id}] Remaining pages to fetch: {len(remaining_requests)}")

        def _page_key(nav_param, start_index):
            try:
                idx = int(start_index)
            except (TypeError, ValueError):
                idx = -1
            return (normalize_nav_for_scan(nav_param or ""), idx)

        async def _consume(results):
            """Process a batch and report which pages it actually answered."""
            answered = set()
            for result in results or ():
                if not isinstance(result, dict) or not result.get("ok"):
                    continue
                nav_param = result.get("navParam")
                # ALWAYS convert - nested content may be in nodriver format
                data = _convert_nodriver_format(result.get("data", {}))
                products = extract_products(data)
                res, sigs = classify_and_slim(store_id, nav_param, products)
                all_results.extend(res)
                all_signals.extend(sigs)
                await _write_results_incremental(res, sigs)
                answered.add(_page_key(nav_param, result.get("startIndex")))
            return answered

        pending = remaining_requests
        for attempt in range(DEEP_PAGE_ATTEMPTS):
            if not pending:
                break
            failed = []
            for i in range(0, len(pending), batch_size):
                batch = pending[i:i+batch_size]
                if debug_callback:
                    debug_callback(f"[nodriver-{worker_id}] Page batch {i//batch_size + 1}: {len(batch)} pages (products={total_products_written}, signals={total_signals_written})")

                answered = set()
                try:
                    results = await _nodriver_make_batch_request(
                        browser, tab, store_id, multi_store_ids, batch, debug_callback
                    )
                    answered = await _consume(results)
                except Exception as e:
                    err_str = str(e)
                    if "Execution context was destroyed" in err_str or "context" in err_str.lower():
                        # Page context lost - try to recover by refreshing.
                        if debug_callback:
                            debug_callback(f"[nodriver-{worker_id}] Context destroyed, refreshing page...")
                        try:
                            await tab.get("https://www.homedepot.com")
                            await asyncio.sleep(3)
                            results = await _nodriver_make_batch_request(
                                browser, tab, store_id, multi_store_ids, batch, debug_callback
                            )
                            answered = await _consume(results)
                        except Exception as retry_e:
                            if debug_callback:
                                debug_callback(f"[nodriver-{worker_id}] Retry also failed: {retry_e}")
                    elif debug_callback:
                        debug_callback(f"[nodriver-{worker_id}] Page batch error: {e}")

                # Whatever the batch did not answer is carried into the next
                # pass rather than being lost between iterations.
                for item in batch:
                    if _page_key(item["navParam"], item["startIndex"]) not in answered:
                        failed.append(item)

                await asyncio.sleep(0.5)  # 0.5s delay between batches

            pending = failed
            if pending and attempt + 1 < DEEP_PAGE_ATTEMPTS:
                if debug_callback:
                    debug_callback(f"[nodriver-{worker_id}] Re-requesting {len(pending)} lost page(s)")
                await asyncio.sleep(2)

        if deep_tracker is not None:
            deep_tracker.add_answered(len(remaining_requests) - len(pending))
        if pending:
            logger.warning(
                "[nodriver-%s] %d of %d deep page(s) unanswered after %d attempt(s)",
                worker_id, len(pending), len(remaining_requests), DEEP_PAGE_ATTEMPTS,
            )

        # Write sorted signals at the end: penny items first, then clearance by % off
        penny_count, clearance_count = await _write_signals_sorted()

        if debug_callback:
            debug_callback(f"[nodriver-{worker_id}] DONE: wrote {total_products_written} products, {penny_count} penny + {clearance_count} clearance signals")

    except Exception as e:
        if debug_callback:
            debug_callback(f"[nodriver-{worker_id}] Session error: {e}")
        import traceback
        traceback.print_exc()
        raise

    finally:
        if browser:
            try:
                browser.stop()
            except:
                pass
        # Clean up proxy extension folder
        if proxy_plugin_path and os.path.exists(proxy_plugin_path):
            try:
                shutil.rmtree(proxy_plugin_path)
            except:
                pass

    return all_results, all_signals


def _browser_worker_scan(
    worker_id: int,
    store_id: str,
    multi_store_ids: List[str],
    nav_params: List[str],
    proxy: str,
    minimized: bool,
    batch_size: int,
    debug_callback,
    block_tracker: "BrowserBlockTracker" = None,
) -> Tuple[List[dict], List[dict]]:
    """
    Browser worker for scanning navparams (sync version for uc/selenium).
    Returns (results, signals) lists.
    """
    all_results = []
    all_signals = []
    driver = None

    try:
        if debug_callback:
            debug_callback(f"[worker-{worker_id}] Starting browser, proxy={proxy or 'DIRECT'}, navparams={len(nav_params)}")

        driver_type, driver_or_config = _create_browser_for_stockcheck(
            headless=False,
            minimized=minimized,
            proxy=proxy,
            prefer_nodriver=False,
        )

        if driver_type == "nodriver":
            # Should not reach here - nodriver workers use _nodriver_worker_scan
            raise RuntimeError("nodriver should use async worker")

        driver = driver_or_config
        driver.set_page_load_timeout(60)

        # Verify IP before warmup
        try:
            driver.get("https://api.ipify.org?format=json")
            ip_text = driver.find_element("tag name", "body").text
            print(f"[worker-{worker_id}] IP {ip_text}")
        except Exception as ip_err:
            if debug_callback:
                debug_callback(f"[worker-{worker_id}] Could not check IP: {ip_err}")

        # Warmup - need to fully load the page and let cookies/session initialize
        if debug_callback:
            debug_callback(f"[worker-{worker_id}] Loading homedepot.com for warmup...")
        driver.get("https://www.homedepot.com")
        time.sleep(4)  # Give more time for page to fully load and session to initialize

        # Phase 1: First page of each navparam to get totals
        first_page_requests = []
        for navp in nav_params:
            norm_nav = navp if navp.startswith("N-") else f"N-{navp}"
            first_page_requests.append({
                "navParam": norm_nav,
                "startIndex": 0,
                "pageSize": PAGE_SIZE,
            })

        # Process first pages in batches
        nav_totals = {}  # navParam -> totalProducts
        first_results = []

        for i in range(0, len(first_page_requests), batch_size):
            batch = first_page_requests[i:i+batch_size]
            if debug_callback:
                debug_callback(f"[worker-{worker_id}] First-page batch {i//batch_size + 1}: {len(batch)} navparams")

            try:
                results = _make_browser_batch_search_request(
                    driver, store_id, multi_store_ids, batch, debug_callback
                )
                first_results.extend(results)
                if block_tracker is not None:
                    block_tracker.record_batch(results)
            except Exception as e:
                if debug_callback:
                    debug_callback(f"[worker-{worker_id}] First-page batch error: {e}")
                continue

            # Outside the try: a decision to stop must not be swallowed by the
            # handler that exists to survive one bad batch.
            if block_tracker is not None:
                block_tracker.check_abort()

            time.sleep(0.0)  # Delay between batches to avoid rate limiting

        # Process first page results
        for result in first_results:
            nav_param = result.get("navParam")
            if not result.get("ok"):
                # Rejected, not empty -- already counted by the tracker above.
                if debug_callback:
                    debug_callback(f"[worker-{worker_id}] First page FAILED for {nav_param}")
                continue

            data = result.get("data", {})
            products = extract_products(data)
            total = extract_total_products(data)
            nav_totals[nav_param] = total

            if debug_callback:
                debug_callback(f"[worker-{worker_id}] navParam={nav_param} total={total} products_in_page={len(products)}")

            # Classify products from first page
            res, sigs = classify_and_slim(store_id, nav_param, products)
            all_results.extend(res)
            all_signals.extend(sigs)

        # Phase 2: Remaining pages
        remaining_requests = []
        for nav_param, total in nav_totals.items():
            if total is None or total <= PAGE_SIZE:
                continue
            indices = compute_indices(total, PAGE_SIZE)
            for start_idx in indices:
                if start_idx == 0:  # Already fetched
                    continue
                remaining_requests.append({
                    "navParam": nav_param,
                    "startIndex": start_idx,
                    "pageSize": PAGE_SIZE,
                })

        if debug_callback:
            debug_callback(f"[worker-{worker_id}] Remaining pages to fetch: {len(remaining_requests)}")

        # Process remaining pages in batches
        for i in range(0, len(remaining_requests), batch_size):
            batch = remaining_requests[i:i+batch_size]
            if debug_callback:
                debug_callback(f"[worker-{worker_id}] Page batch {i//batch_size + 1}: {len(batch)} pages")

            try:
                results = _make_browser_batch_search_request(
                    driver, store_id, multi_store_ids, batch, debug_callback
                )

                for result in results:
                    if not result.get("ok"):
                        continue
                    nav_param = result.get("navParam")
                    data = result.get("data", {})
                    products = extract_products(data)
                    res, sigs = classify_and_slim(store_id, nav_param, products)
                    all_results.extend(res)
                    all_signals.extend(sigs)

            except Exception as e:
                if debug_callback:
                    debug_callback(f"[worker-{worker_id}] Page batch error: {e}")
                continue

            time.sleep(0.0)  # Delay between batches to avoid rate limiting

    except Exception as e:
        msg = f"[worker-{worker_id}] Session error (proxy={proxy or 'DIRECT'}): {e}"
        logger.error(msg)
        if debug_callback:
            debug_callback(msg)
        raise RuntimeError(msg) from e

    finally:
        if driver:
            # Clean up proxy extension directory if it exists
            proxy_ext_dir = getattr(driver, '_proxy_ext_dir', None)
            try:
                driver.quit()
            except:
                pass
            if proxy_ext_dir and os.path.exists(proxy_ext_dir):
                try:
                    shutil.rmtree(proxy_ext_dir)
                except:
                    pass

    return all_results, all_signals


def _check_nodriver_available() -> bool:
    """Check if nodriver is available."""
    try:
        import nodriver  # noqa: F401  -- availability probe, not a use
        return True
    except ImportError:
        return False


def _check_playwright_available() -> bool:
    """Check if playwright is available."""
    try:
        from playwright.async_api import async_playwright  # noqa: F401  -- availability probe, not a use
        return True
    except ImportError:
        return False


async def _playwright_worker_scan(
    worker_id: int,
    store_id: str,
    multi_store_ids: List[str],
    nav_params: List[str],
    proxy: str,
    batch_size: int,
    debug_callback,
    block_tracker: "BrowserBlockTracker" = None,
    output_file: str = None,
    clearance_file: str = None,
    file_lock: asyncio.Lock = None,
) -> Tuple[List[dict], List[dict]]:
    """
    Async browser worker for scanning navparams using Playwright.
    Playwright natively supports authenticated proxies.
    Writes results incrementally to files.
    Returns (results, signals) lists.
    """
    from playwright.async_api import async_playwright
    from urllib.parse import urlparse

    all_results = []
    all_signals = []
    total_products_written = 0
    total_signals_written = 0
    browser = None
    playwright = None

    async def _write_results_incremental(res_list, sig_list):
        """Write results to file incrementally with file locking."""
        nonlocal total_products_written, total_signals_written
        if output_file and res_list:
            lines = [orjson.dumps(r).decode("utf-8") + "\n" for r in res_list]
            content = "".join(lines)
            if file_lock:
                async with file_lock:
                    with open(output_file, "a", encoding="utf-8") as f:
                        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                        try:
                            f.write(content)
                        finally:
                            fcntl.flock(f.fileno(), fcntl.LOCK_UN)
            else:
                with open(output_file, "a", encoding="utf-8") as f:
                    f.write(content)
            total_products_written += len(res_list)
        if sig_list:
            total_signals_written += len(sig_list)
            for s in sig_list:
                log_signal_found(s)

    async def _write_signals_sorted():
        """Write sorted signals: penny items first, then clearance by % off."""
        if not clearance_file or not all_signals:
            return 0, 0

        penny_items = []
        clearance_items = []

        for s in all_signals:
            sig_type = s.get("type")
            if sig_type == "penny":
                penny_items.append(s)
            elif sig_type == "clearance":
                clearance_data = s.get("clearance")
                if clearance_data and isinstance(clearance_data, dict):
                    has_dollar_off = clearance_data.get("dollarOff") is not None
                    has_pct_off = clearance_data.get("percentageOff") is not None
                    has_value = clearance_data.get("value") is not None
                    is_null_type = clearance_data.get("type") == "null"
                    if not is_null_type and (has_dollar_off or has_pct_off or has_value):
                        clearance_items.append(s)

        def get_discount_pct(sig):
            try:
                c = sig.get("clearance") or {}
                return float(c.get("percentageOff") or 0)
            except:
                return 0

        clearance_items.sort(key=get_discount_pct, reverse=True)

        lines = []
        seen = set()
        for s in penny_items:
            key = (str(s.get("itemId")), s.get("type"))
            if key not in seen:
                seen.add(key)
                lines.append(orjson.dumps({"itemId": key[0], "type": key[1]}).decode("utf-8") + "\n")
        for s in clearance_items:
            key = (str(s.get("itemId")), s.get("type"))
            if key not in seen:
                seen.add(key)
                lines.append(orjson.dumps({"itemId": key[0], "type": key[1]}).decode("utf-8") + "\n")

        content = "".join(lines)
        if file_lock:
            async with file_lock:
                with open(clearance_file, "a", encoding="utf-8") as f:
                    fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                    try:
                        f.write(content)
                    finally:
                        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        else:
            with open(clearance_file, "a", encoding="utf-8") as f:
                f.write(content)

        return len(penny_items), len(clearance_items)

    try:
        if debug_callback:
            debug_callback(f"[playwright-{worker_id}] Starting browser, proxy={proxy or 'DIRECT'}, navparams={len(nav_params)}")

        playwright = await async_playwright().start()

        # Build proxy config for Playwright
        proxy_config = None
        if proxy:
            parsed = urlparse(proxy)
            proxy_config = {
                "server": f"{parsed.scheme or 'http'}://{parsed.hostname}:{parsed.port or 80}",
            }
            if parsed.username:
                proxy_config["username"] = parsed.username
            if parsed.password:
                proxy_config["password"] = parsed.password
            if debug_callback:
                debug_callback(f"[playwright-{worker_id}] Proxy config: server={proxy_config['server']}, user={parsed.username}")

        # Launch browser with proxy and stealth settings
        browser = await playwright.chromium.launch(
            headless=False,
            proxy=proxy_config,
            args=[
                "--disable-blink-features=AutomationControlled",
                "--disable-features=IsolateOrigins,site-per-process",
                "--no-sandbox",
                "--disable-dev-shm-usage",
            ],
        )

        # Create context with realistic settings
        context = await browser.new_context(
            viewport={"width": 1920, "height": 1080},
            # Was pinned to a stale major while the real binary was far newer --
            # the same UA-vs-TLS mismatch that produced 206s. Match it or omit it.
            **({"user_agent": browser_identity.local_chrome_user_agent()}
               if browser_identity.local_chrome_user_agent() else {}),
            locale="en-US",
            timezone_id="America/New_York",
        )

        # Apply stealth to avoid detection
        try:
            from playwright_stealth import stealth_async
            page = await context.new_page()
            await stealth_async(page)
            if debug_callback:
                debug_callback(f"[playwright-{worker_id}] Applied stealth mode")
        except ImportError:
            page = await context.new_page()
            if debug_callback:
                debug_callback(f"[playwright-{worker_id}] playwright-stealth not available, running without stealth")

        # Check IP before visiting Home Depot
        try:
            await page.goto("https://api.ipify.org?format=json", timeout=15000)
            ip_text = await page.inner_text("body")
            print(f"[playwright-{worker_id}] IP {ip_text}")
            if debug_callback:
                debug_callback(f"[playwright-{worker_id}] Current IP: {ip_text}")
        except Exception as ip_err:
            if debug_callback:
                debug_callback(f"[playwright-{worker_id}] Could not check IP: {ip_err}")

        # Warmup - navigate to Home Depot
        if debug_callback:
            debug_callback(f"[playwright-{worker_id}] Loading homedepot.com for warmup...")
        await page.goto("https://www.homedepot.com", timeout=30000)
        await asyncio.sleep(3)

        # JavaScript function to make batch requests
        async def make_batch_request(requests_data):
            payloads = []
            for req in requests_data:
                payloads.append({
                    "navParam": req["navParam"],
                    "startIndex": req["startIndex"],
                    "pageSize": req["pageSize"],
                    "payload": {
                        "operationName": "searchModel",
                        "variables": {
                            "storeId": store_id,
                            "navParam": req["navParam"],
                            "storefilter": STORE_FILTER,
                            "keyword": None,
                            "additionalSearchParams": {"multiStoreIds": multi_store_ids if multi_store_ids else [store_id]},
                            "startIndex": req["startIndex"],
                            "pageSize": req["pageSize"],
                        },
                        "query": BROWSER_SEARCH_QUERY,
                    }
                })

            js_code = """
            async (payloads) => {
                const delay = ms => new Promise(resolve => setTimeout(resolve, ms));
                const MINI_BATCH_SIZE = 10;
                const MINI_BATCH_DELAY_MS = 500;

                const fetchSearch = async (item, index) => {
                    try {
                        const response = await fetch('https://www.homedepot.com/federation-gateway/graphql?opname=searchModel', {
                            method: 'POST',
                            headers: {
                                'accept': '*/*',
                                'content-type': 'application/json',
                                'x-experience-name': 'general-merchandise',
                            },
                            body: JSON.stringify(item.payload),
                            credentials: 'include'
                        });
                        const data = await response.json();
                        return {
                            navParam: item.navParam,
                            startIndex: item.startIndex,
                            pageSize: item.pageSize,
                            status: response.status,
                            ok: response.ok,
                            data: data
                        };
                    } catch (error) {
                        return {
                            navParam: item.navParam,
                            startIndex: item.startIndex,
                            pageSize: item.pageSize,
                            status: 0,
                            ok: false,
                            error: error.toString()
                        };
                    }
                };

                const results = [];
                for (let i = 0; i < payloads.length; i += MINI_BATCH_SIZE) {
                    const batch = payloads.slice(i, i + MINI_BATCH_SIZE);
                    const batchPromises = batch.map((item, idx) => fetchSearch(item, i + idx));
                    const batchResults = await Promise.all(batchPromises);
                    results.push(...batchResults);
                    if (i + MINI_BATCH_SIZE < payloads.length) {
                        await delay(MINI_BATCH_DELAY_MS);
                    }
                }
                return results;
            }
            """
            return await page.evaluate(js_code, payloads)

        # Phase 1: First page of each navparam
        first_page_requests = []
        for navp in nav_params:
            norm_nav = navp if navp.startswith("N-") else f"N-{navp}"
            first_page_requests.append({
                "navParam": norm_nav,
                "startIndex": 0,
                "pageSize": PAGE_SIZE,
            })

        nav_totals = {}

        for i in range(0, len(first_page_requests), batch_size):
            batch = first_page_requests[i:i+batch_size]
            if debug_callback:
                debug_callback(f"[playwright-{worker_id}] First-page batch {i//batch_size + 1}: {len(batch)} navparams (products={total_products_written}, signals={total_signals_written})")

            try:
                results = await make_batch_request(batch)
                if block_tracker is not None:
                    block_tracker.record_batch(results)

                for result in results:
                    if not isinstance(result, dict):
                        continue
                    nav_param = result.get("navParam")
                    if not result.get("ok"):
                        # Rejected, not empty -- counted by the tracker above.
                        if debug_callback:
                            debug_callback(f"[playwright-{worker_id}] FAILED {nav_param} status={result.get('status')}")
                        continue

                    data = result.get("data", {})
                    products = extract_products(data)
                    total = extract_total_products(data)
                    nav_totals[nav_param] = total

                    if debug_callback:
                        debug_callback(f"[playwright-{worker_id}] {nav_param}: total={total} products={len(products)}")

                    res, sigs = classify_and_slim(store_id, nav_param, products)
                    all_results.extend(res)
                    all_signals.extend(sigs)
                    await _write_results_incremental(res, sigs)

            except Exception as e:
                if debug_callback:
                    debug_callback(f"[playwright-{worker_id}] First-page batch error: {e}")
                # Try to recover
                try:
                    await page.goto("https://www.homedepot.com", timeout=30000)
                    await asyncio.sleep(2)
                except:
                    pass
                continue

            # Outside the try: a decision to stop must not be swallowed by the
            # handler that exists to survive one bad batch.
            if block_tracker is not None:
                block_tracker.check_abort()

            await asyncio.sleep(0.5)

        # Phase 2: Remaining pages
        remaining_requests = []
        for nav_param, total in nav_totals.items():
            if total is None or total <= PAGE_SIZE:
                continue
            indices = compute_indices(total, PAGE_SIZE)
            for start_idx in indices:
                if start_idx == 0:
                    continue
                remaining_requests.append({
                    "navParam": nav_param,
                    "startIndex": start_idx,
                    "pageSize": PAGE_SIZE,
                })

        if debug_callback:
            debug_callback(f"[playwright-{worker_id}] Remaining pages: {len(remaining_requests)}")

        for i in range(0, len(remaining_requests), batch_size):
            batch = remaining_requests[i:i+batch_size]
            if debug_callback:
                debug_callback(f"[playwright-{worker_id}] Page batch {i//batch_size + 1}: {len(batch)} pages (products={total_products_written})")

            try:
                results = await make_batch_request(batch)

                for result in results:
                    if not isinstance(result, dict) or not result.get("ok"):
                        continue
                    nav_param = result.get("navParam")
                    data = result.get("data", {})
                    products = extract_products(data)
                    res, sigs = classify_and_slim(store_id, nav_param, products)
                    all_results.extend(res)
                    all_signals.extend(sigs)
                    await _write_results_incremental(res, sigs)

            except Exception as e:
                if debug_callback:
                    debug_callback(f"[playwright-{worker_id}] Page batch error: {e}")
                try:
                    await page.goto("https://www.homedepot.com", timeout=30000)
                    await asyncio.sleep(2)
                except:
                    pass
                continue

            await asyncio.sleep(0.5)

        # Write sorted signals
        penny_count, clearance_count = await _write_signals_sorted()

        if debug_callback:
            debug_callback(f"[playwright-{worker_id}] DONE: {total_products_written} products, {penny_count} penny + {clearance_count} clearance signals")

    except Exception as e:
        if debug_callback:
            debug_callback(f"[playwright-{worker_id}] Session error: {e}")
        import traceback
        traceback.print_exc()

    finally:
        if browser:
            try:
                await browser.close()
            except:
                pass
        if playwright:
            try:
                await playwright.stop()
            except:
                pass

    return all_results, all_signals


async def _scan_all_browser_playwright(
    nav_params: List[str],
    store_id: str,
    multi_store_ids: List[str],
    output_file: str,
    clearance_file: str,
    proxies: List[str] = None,
    num_browsers: int = 1,
    batch_size: int = 15,
    debug: bool = False,
):
    """
    Async browser scanning using Playwright.
    Playwright natively supports authenticated proxies (username:password).
    """
    # Clear output files at start
    # Truncate both outputs; workers append from here on.
    with open(output_file, "w", encoding="utf-8"):
        pass
    with open(clearance_file, "w", encoding="utf-8"):
        pass
    ensure_files_exist([ERROR_LOG_FILE])

    def debug_callback(msg):
        if debug:
            logger.debug(msg)
            print(msg, file=sys.stderr)

    if not proxies:
        proxies = [None]

    # Determine actual number of browsers
    actual_browsers = min(num_browsers, len(nav_params))
    if proxies[0] is not None:
        actual_browsers = min(actual_browsers, len(proxies))

    logger.info(f"[playwright] Starting {actual_browsers} browser session(s) for {len(nav_params)} navparams")
    print(f"[playwright] Starting {actual_browsers} browser session(s) for {len(nav_params)} navparams", file=sys.stderr)

    # Distribute navparams
    worker_navparams = [[] for _ in range(actual_browsers)]
    for i, navp in enumerate(nav_params):
        worker_navparams[i % actual_browsers].append(navp)

    for i, params in enumerate(worker_navparams):
        logger.info(f"[playwright] Worker {i}: {len(params)} navparams")
        print(f"[playwright] Worker {i}: {len(params)} navparams", file=sys.stderr)

    # Assign proxies (randomized per run)
    worker_proxies = _assign_worker_proxies_random(proxies, len(worker_navparams))

    # Shared file lock
    file_lock = asyncio.Lock()

    # Create tasks
    all_results = []
    all_signals = []
    tasks = []
    # Shared for the same reason as the other paths: the session is what gets
    # rejected, not the individual worker.
    block_tracker = BrowserBlockTracker()

    for worker_id, (params, proxy) in enumerate(zip(worker_navparams, worker_proxies)):
        if not params:
            continue
        task = _playwright_worker_scan(
            worker_id,
            store_id,
            multi_store_ids,
            params,
            proxy,
            batch_size,
            debug_callback if debug else None,
            block_tracker=block_tracker,
            output_file=output_file,
            clearance_file=clearance_file,
            file_lock=file_lock,
        )
        tasks.append(task)

    # Run all workers
    results_list = await asyncio.gather(*tasks, return_exceptions=True)

    for result in results_list:
        if isinstance(result, Exception):
            logger.error(f"[playwright] Worker error: {result}")
        else:
            results, signals = result
            all_results.extend(results)
            all_signals.extend(signals)

    _raise_if_blocked(block_tracker, nav_params, "playwright")

    return all_results, all_signals


async def _scan_all_browser_nodriver(
    nav_params: List[str],
    store_id: str,
    multi_store_ids: List[str],
    output_file: str,
    clearance_file: str,
    proxies: List[str] = None,
    num_browsers: int = 1,
    batch_size: int = 15,
    debug: bool = False,
):
    """
    Async version of scan_all_browser using nodriver.
    Supports authenticated proxies via Chrome extension.
    Results are written incrementally to files.
    Batches are sent in parallel for speed.
    """
    # Clear output files at start (workers will append)
    # Truncate both outputs; workers append from here on.
    with open(output_file, "w", encoding="utf-8"):
        pass
    with open(clearance_file, "w", encoding="utf-8"):
        pass
    ensure_files_exist([ERROR_LOG_FILE])

    def debug_callback(msg):
        if debug:
            logger.debug(msg)
            print(msg, file=sys.stderr)

    if not proxies:
        proxies = [None]

    # Determine actual number of browsers
    actual_browsers = min(num_browsers, len(nav_params))
    if proxies[0] is not None:
        actual_browsers = min(actual_browsers, len(proxies))

    logger.info(f"[nodriver] Starting {actual_browsers} browser session(s) for {len(nav_params)} navparams")
    print(f"[nodriver] Starting {actual_browsers} browser session(s) for {len(nav_params)} navparams", file=sys.stderr)

    # Distribute navparams across workers (round-robin distribution)
    worker_navparams = [[] for _ in range(actual_browsers)]
    for i, navp in enumerate(nav_params):
        worker_navparams[i % actual_browsers].append(navp)

    # Log distribution
    for i, params in enumerate(worker_navparams):
        logger.info(f"[nodriver] Worker {i}: {len(params)} navparams")
        print(f"[nodriver] Worker {i}: {len(params)} navparams", file=sys.stderr)

    # Assign proxies (randomized per run)
    worker_proxies = _assign_worker_proxies_random(proxies, len(worker_navparams))

    # Create shared file lock for safe concurrent writes
    file_lock = asyncio.Lock()

    # Run workers concurrently using asyncio
    all_results = []
    all_signals = []

    # One tracker shared by every worker: the gateway rejects the *session*, so
    # a per-worker view would each see a fraction of the evidence and none of
    # them would cross the threshold.
    block_tracker = BrowserBlockTracker()
    # Pagination is accounted for separately: losing first pages means we never
    # learned a category exists, losing deep pages means we found it and then
    # dropped the part holding the clearance.
    deep_tracker = DeepPageTracker()

    tasks = []
    for worker_id, (params, proxy) in enumerate(zip(worker_navparams, worker_proxies)):
        if not params:
            continue
        task = _nodriver_worker_scan(
            worker_id,
            store_id,
            multi_store_ids,
            params,
            proxy,
            True,  # minimized
            batch_size,
            debug_callback if debug else None,
            output_file=output_file,
            clearance_file=clearance_file,
            file_lock=file_lock,
            block_tracker=block_tracker,
            deep_tracker=deep_tracker,
        )
        tasks.append(task)

    # Run all workers concurrently
    results_list = await asyncio.gather(*tasks, return_exceptions=True)

    worker_failures = 0
    for result in results_list:
        if isinstance(result, Exception):
            logger.error(f"[nodriver] Worker error: {result}")
            worker_failures += 1
        else:
            results, signals = result
            all_results.extend(results)
            all_signals.extend(signals)

    _raise_if_blocked(block_tracker, nav_params, "nodriver")
    _raise_if_pages_lost(deep_tracker, "nodriver")

    if worker_failures and worker_failures == len(tasks):
        raise RuntimeError("All nodriver workers failed before producing results.")
    if not all_results and nav_params:
        raise RuntimeError("Nodriver scan produced 0 products; browser startup or upstream API likely failed.")

    return all_results, all_signals


def scan_all_browser(
    nav_params: List[str],
    store_id: str,
    multi_store_ids: List[str],
    output_file: str,
    clearance_file: str,
    proxies: List[str] = None,
    num_browsers: int = 1,
    batch_size: int = 15,
    debug: bool = False,
    use_nodriver: bool = False,
):
    """
    Scan all navparams using browser-based requests.
    Bypasses Akamai by making requests from within the browser context.

    If use_nodriver=True, uses nodriver (async) which supports authenticated proxies.
    Otherwise uses undetected-chromedriver or selenium (sync).
    Requests within each batch are sent in parallel for speed.
    """
    import concurrent.futures

    ensure_files_exist([output_file, clearance_file, ERROR_LOG_FILE])

    def debug_callback(msg):
        if debug:
            logger.debug(msg)
            print(msg, file=sys.stderr)

    # Check if we should use async browser (for authenticated proxies)
    has_auth_proxies = proxies and any('@' in p for p in proxies if p)
    nodriver_available = _check_nodriver_available()

    if use_nodriver or has_auth_proxies:
        # Prefer nodriver for authenticated proxies (uses local proxy forwarder + undetected browser)
        # Playwright gets detected as a bot by Akamai, so we avoid it
        if nodriver_available:
            logger.info("[browser] Using nodriver with local proxy forwarder (undetected browser)")
            print("[browser] Using nodriver with local proxy forwarder (undetected browser)", file=sys.stderr)
            try:
                all_results, all_signals = asyncio.run(_scan_all_browser_nodriver(
                    nav_params=nav_params,
                    store_id=store_id,
                    multi_store_ids=multi_store_ids,
                    output_file=output_file,
                    clearance_file=clearance_file,
                    proxies=proxies,
                    num_browsers=num_browsers,
                    batch_size=batch_size,
                    debug=debug,
                ))
                logger.info(f"[nodriver] Done. Results: {len(all_results)} products, {len(all_signals)} signals")
                print(f"[nodriver] Done. Results: {len(all_results)} products", file=sys.stderr)
            finally:
                # Clean up local proxy forwarders
                if _proxy_manager is not None:
                    _proxy_manager.cleanup()
            return
        else:
            # If caller passes authenticated proxies but nodriver isn't installed, we cannot proceed.
            # IMPORTANT: do not silently "succeed" here (bot would think scan ran and show "No clearance").
            raise RuntimeError(
                "nodriver not available for authenticated proxies. "
                "Install nodriver (pip install nodriver) or remove auth proxies, "
                "or run with --no-proxy for DIRECT browser mode."
            )
    else:
        # Use sync path (uc/selenium)
        if not proxies:
            proxies = [None]

        # Determine actual number of browsers
        actual_browsers = min(num_browsers, len(nav_params))
        if proxies[0] is not None:
            actual_browsers = min(actual_browsers, len(proxies))

        logger.info(f"[browser] Starting {actual_browsers} browser session(s) for {len(nav_params)} navparams")
        print(f"[browser] Starting {actual_browsers} browser session(s) for {len(nav_params)} navparams", file=sys.stderr)

        # Distribute navparams across workers
        worker_navparams = []
        for i in range(actual_browsers):
            params = nav_params[i::actual_browsers]
            if params:
                worker_navparams.append(params)

        # Assign proxies (randomized per run)
        worker_proxies = _assign_worker_proxies_random(proxies, len(worker_navparams))

        # Run workers
        all_results = []
        all_signals = []
        worker_errors = []
        # One tracker shared by every worker: the gateway rejects the *session*,
        # so a per-worker view would each see a fraction of the evidence and
        # none of them would cross the threshold.
        block_tracker = BrowserBlockTracker()

        with concurrent.futures.ThreadPoolExecutor(max_workers=len(worker_navparams)) as executor:
            futures = []
            for worker_id, (params, proxy) in enumerate(zip(worker_navparams, worker_proxies)):
                future = executor.submit(
                    _browser_worker_scan,
                    worker_id,
                    store_id,
                    multi_store_ids,
                    params,
                    proxy,
                    True,  # minimized
                    batch_size,
                    debug_callback if debug else None,
                    block_tracker,
                )
                futures.append(future)

            for future in concurrent.futures.as_completed(futures):
                try:
                    results, signals = future.result()
                    all_results.extend(results)
                    all_signals.extend(signals)
                except Exception as e:
                    logger.error(f"[browser] Worker error: {e}")
                    worker_errors.append(str(e))

        # Diagnose rejection before falling back: Playwright would retry from
        # the same address the gateway just refused, and a "successful" retry
        # that only covers part of the list is the failure this guards against.
        _raise_if_blocked(block_tracker, nav_params, "browser")

        if worker_errors and (len(worker_errors) == len(worker_navparams) or not all_results):
            # UC/selenium startup can fail on some Python/runtime combos (for example
            # distutils removal or mismatched chromedriver builds). Retry via Playwright
            # when available instead of silently returning empty files.
            if _check_playwright_available():
                logger.warning("[browser] All sync browser workers failed; retrying with Playwright fallback.")
                all_results, all_signals = asyncio.run(_scan_all_browser_playwright(
                    nav_params=nav_params,
                    store_id=store_id,
                    multi_store_ids=multi_store_ids,
                    output_file=output_file,
                    clearance_file=clearance_file,
                    proxies=proxies,
                    num_browsers=num_browsers,
                    batch_size=batch_size,
                    debug=debug,
                ))
            else:
                first_error = worker_errors[0] if worker_errors else "unknown"
                raise RuntimeError(
                    "All browser workers failed before producing results. "
                    f"First error: {first_error}"
                )

    # Write results
    with open(output_file, "w", encoding="utf-8") as f:
        for r in all_results:
            f.write(orjson.dumps(r).decode("utf-8") + "\n")

    logger.info(f"[browser] Wrote {len(all_results)} products to {output_file}")

    # Write signals (pennies first, then clearances by % off)
    def _pct_off(sig: dict) -> float:
        c = sig.get("clearance") or {}
        try:
            return float(c.get("percentageOff") or 0)
        except Exception:
            return 0.0

    pennies = [s for s in all_signals if s.get("type") == "penny"]
    clearances = [s for s in all_signals if s.get("type") == "clearance"]
    clearances_sorted = sorted(clearances, key=_pct_off, reverse=True)

    minimal_lines = []
    seen = set()
    for s in itertools.chain(pennies, clearances_sorted):
        key = (str(s.get("itemId")), s.get("type"))
        if key in seen:
            continue
        seen.add(key)
        minimal_lines.append({"itemId": key[0], "type": key[1]})

    with open(clearance_file, "w", encoding="utf-8") as fc:
        for obj in minimal_lines:
            fc.write(orjson.dumps(obj).decode("utf-8") + "\n")

    logger.info(f"[browser] Wrote {len(minimal_lines)} signals to {clearance_file} (penny={len(pennies)}, clearance={len(clearances_sorted)})")
    print(f"[browser] Done. Results: {len(all_results)} products, {len(minimal_lines)} signals", file=sys.stderr)


# ------------------------------------------------------------------------------
# --------------------------------- CLI / MAIN ---------------------------------
# ------------------------------------------------------------------------------

def main():
    global NAVPARAMS_FILE
    global ASYNC_CONCURRENCY, PER_PROXY_RPS, PER_PROXY_MIN_INTERVAL
    global PER_ROUTE_CONCURRENCY, DIRECT_ROUTE_CONCURRENCY
    global ENABLE_GLOBAL_JITTER, GLOBAL_REQUEST_JITTER_MS_MIN, GLOBAL_REQUEST_JITTER_MS_MAX
    global PROXY_VALIDATE, PROXY_VALIDATE_LIMIT, PROXY_VALIDATE_CONCURRENCY
    global GENERICERROR_206_DISABLE_THRESHOLD, GENERICERROR_206_COOLDOWN_SECS
    parser = argparse.ArgumentParser(description="Ultra-fast Home Depot clearance scan (async httpx/HTTP2).")
    parser.add_argument("--store-id",  required=True, help="Primary store ID to use")
    parser.add_argument("--user-id",   required=True, help="User ID for naming output files")
    parser.add_argument("--debug",     action="store_true", help="Enable debug logging to api_debug.log + console")
    parser.add_argument("--store-ids", help="Comma-separated list of additional store IDs for multiStoreIds")
    parser.add_argument("--allow-direct", action="store_true", help="Also use a direct (no-proxy) client alongside proxies")
    parser.add_argument("--proxy-only", action="store_true", help="Disable direct (no-proxy) fallback route")
    parser.add_argument("--no-proxy", action="store_true", help="Disable proxies and run direct only")
    parser.add_argument("--navparams", type=str, default=None, help="Path to nav params file (optional)")
    parser.add_argument("--limit", type=int, default=None, help="Limit number of nav params (debug)")
    parser.add_argument("--concurrency", type=int, default=None, help="Global async concurrency (default: env ASYNC_CONCURRENCY)")
    parser.add_argument("--per-proxy-rps", type=float, default=None, help="Per-route request starts per second (0 to disable pacing)")
    parser.add_argument("--route-concurrency", type=int, default=None, help="Max in-flight requests per proxy route")
    parser.add_argument("--direct-concurrency", type=int, default=None, help="Max in-flight requests for DIRECT route")
    parser.add_argument("--no-jitter", action="store_true", help="Disable per-request jitter")
    parser.add_argument("--jitter-min", type=int, default=None, help="Min jitter ms when enabled")
    parser.add_argument("--jitter-max", type=int, default=None, help="Max jitter ms when enabled")
    parser.add_argument("--skip-proxy-validate", action="store_true", help="Skip proxy validation step")
    parser.add_argument("--proxy-file", type=str, default=None,
                        help="Path to a proxy pool file (default: proxies.txt beside this script). "
                             "check_proxies.py writes graded pools in this format.")
    parser.add_argument("--max-proxies", type=int, default=None, help="Maximum proxies to load from proxies.txt")
    parser.add_argument("--genericerror-206-disable-threshold", type=int, default=None,
                        help="Disable a proxy after this many consecutive 206 GenericError responses")
    parser.add_argument("--genericerror-206-cooldown", type=int, default=None,
                        help="Cooldown seconds for 206 GenericError when not disabling immediately")
    parser.add_argument("--fast", action="store_true", help="Aggressive speed profile (higher concurrency, no jitter, faster pacing)")
    parser.add_argument("--browser", action="store_true", help="Use browser-based API requests (bypasses Akamai)")
    parser.add_argument("--multi-browser", type=int, default=1, help="Number of parallel browser sessions for --browser mode")
    args = parser.parse_args()

    setup_logging(args.debug, args.user_id)

    if args.navparams:
        NAVPARAMS_FILE = args.navparams

    # Optional speed profile overrides (can be refined by explicit args below).
    if args.fast:
        ASYNC_CONCURRENCY = max(ASYNC_CONCURRENCY, 200)
        PER_PROXY_RPS = max(PER_PROXY_RPS, 12.0)
        PER_PROXY_MIN_INTERVAL = 0.0 if PER_PROXY_RPS <= 0 else (1.0 / PER_PROXY_RPS)
        PER_ROUTE_CONCURRENCY = max(PER_ROUTE_CONCURRENCY, 4)
        DIRECT_ROUTE_CONCURRENCY = max(DIRECT_ROUTE_CONCURRENCY, 16)
        ENABLE_GLOBAL_JITTER = False
        GLOBAL_REQUEST_JITTER_MS_MIN = 0
        GLOBAL_REQUEST_JITTER_MS_MAX = 0
        PROXY_VALIDATE = False
        PROXY_VALIDATE_CONCURRENCY = max(PROXY_VALIDATE_CONCURRENCY, 20)

    # Explicit overrides
    if args.concurrency is not None and args.concurrency > 0:
        ASYNC_CONCURRENCY = int(args.concurrency)
    if args.per_proxy_rps is not None:
        PER_PROXY_RPS = float(args.per_proxy_rps)
        PER_PROXY_MIN_INTERVAL = 0.0 if PER_PROXY_RPS <= 0 else (1.0 / PER_PROXY_RPS)
    if args.route_concurrency is not None and args.route_concurrency > 0:
        PER_ROUTE_CONCURRENCY = int(args.route_concurrency)
        # Keep DIRECT in sync unless explicitly set.
        if args.direct_concurrency is None:
            DIRECT_ROUTE_CONCURRENCY = max(DIRECT_ROUTE_CONCURRENCY, PER_ROUTE_CONCURRENCY)
    if args.direct_concurrency is not None and args.direct_concurrency > 0:
        DIRECT_ROUTE_CONCURRENCY = int(args.direct_concurrency)
    if args.no_jitter:
        ENABLE_GLOBAL_JITTER = False
        GLOBAL_REQUEST_JITTER_MS_MIN = 0
        GLOBAL_REQUEST_JITTER_MS_MAX = 0
    if args.jitter_min is not None:
        GLOBAL_REQUEST_JITTER_MS_MIN = max(0, int(args.jitter_min))
    if args.jitter_max is not None:
        GLOBAL_REQUEST_JITTER_MS_MAX = max(0, int(args.jitter_max))
    if args.skip_proxy_validate:
        PROXY_VALIDATE = False
    if args.genericerror_206_disable_threshold is not None:
        GENERICERROR_206_DISABLE_THRESHOLD = max(1, int(args.genericerror_206_disable_threshold))
    if args.genericerror_206_cooldown is not None:
        GENERICERROR_206_COOLDOWN_SECS = max(1, int(args.genericerror_206_cooldown))

    # Prime headers early for clearer debug logs.
    _ = get_request_headers()

    store_id = args.store_id
    user_id  = args.user_id
    MULTI_STORE_IDS = [s.strip() for s in (args.store_ids or "").split(",") if s.strip()]

    logger.info(f"Arguments → Primary Store: {store_id}, MultiStore IDs: {MULTI_STORE_IDS or [store_id]}, UserID: {user_id}")
    logger.info(
        f"Runtime → PAGE_SIZE=24 (forced), ASYNC_CONCURRENCY={ASYNC_CONCURRENCY} "
        f"route_concurrency={PER_ROUTE_CONCURRENCY} direct_concurrency={DIRECT_ROUTE_CONCURRENCY}"
    )
    logger.info(
        f"Pacing → global_sem={ASYNC_CONCURRENCY} per_route_rps={PER_PROXY_RPS:g} "
        f"jitter={'on' if ENABLE_GLOBAL_JITTER else 'off'} "
        f"[{GLOBAL_REQUEST_JITTER_MS_MIN}-{GLOBAL_REQUEST_JITTER_MS_MAX}ms] "
        f"206_GenericError: cooldown={GENERICERROR_206_COOLDOWN_SECS}s disable_after={GENERICERROR_206_DISABLE_THRESHOLD}"
    )
    if not PROXY_VALIDATE:
        logger.info("Proxy validation disabled")

    store_ids_flag = args.store_ids if args.store_ids else store_id
    OUTPUT_FILE    = f"{user_id}.stockcheck.{store_ids_flag}.jsonl"
    CLEARANCE_FILE = f"{user_id}.signals.{store_ids_flag}.jsonl"

    proxies = [] if args.no_proxy else load_proxies(
        args.proxy_file,
        limit=args.max_proxies if args.max_proxies is not None else MAX_PROXIES,
    )
    if proxies:
        logger.info(f"Proxy pool: {len(proxies)} proxies. Randomized per run; bad ones cooled down.")
    else:
        logger.warning("No proxies loaded. Requests will run DIRECT (no proxy).")

    allow_direct = (not args.proxy_only) and bool(args.allow_direct or ALLOW_DIRECT_FALLBACK)
    if proxies and not allow_direct:
        logger.info("Direct fallback disabled (use --allow-direct or set ALLOW_DIRECT_FALLBACK=1 to enable; or remove --proxy-only).")

    params = load_nav_params(limit=args.limit)
    if not params:
        logger.info("No nav params left to process")
        return

    # Browser mode - use browser with JavaScript fetch from within browser
    if args.browser:
        logger.info(f"[browser] Browser mode enabled with {args.multi_browser} session(s)")

        # Check if we have nodriver for authenticated proxy support
        nodriver_available = _check_nodriver_available()
        browser_proxies = None

        # Prefer nodriver whenever it is available, not only for authenticated
        # proxies.
        #
        # undetected-chromedriver 3.5.5 (the pinned version) does not work with
        # current Chrome at all: on Chrome 151 it fails with "no such window:
        # target window already closed / web view not found", headless *and*
        # headed. So on any host with an up-to-date browser the fallback was
        # dead -- and this is the fallback that exists precisely for when the
        # API path is being blocked, i.e. exactly when you need it.
        #
        # nodriver is undetected-chromedriver's successor from the same author
        # and drives Chrome 151 fine. UC stays as the fallback for hosts that
        # lack nodriver.
        use_nodriver = nodriver_available
        if not nodriver_available:
            logger.warning(
                "[browser] nodriver unavailable; falling back to undetected-chromedriver, "
                "which is known to fail on Chrome 115+. Install nodriver if browser mode errors."
            )

        if proxies:
            auth_proxies = [p for p in proxies if '@' in p]
            non_auth_proxies = [p for p in proxies if '@' not in p]

            if auth_proxies:
                if nodriver_available:
                    # nodriver can handle authenticated proxies via extension
                    browser_proxies = proxies  # Use all proxies
                    use_nodriver = True
                    logger.info(f"[browser] Using nodriver with {len(auth_proxies)} authenticated + {len(non_auth_proxies)} non-auth proxies")
                else:
                    # nodriver is missing: convert auth proxies into local no-auth forwarders
                    # so UC/Selenium can use them via --proxy-server=127.0.0.1:PORT.
                    logger.warning(
                        f"[browser] nodriver not available - converting {len(auth_proxies)} authenticated proxies "
                        "through local_proxy_forwarder.py"
                    )
                    forwarded_auth_proxies = []
                    try:
                        proxy_manager = _get_proxy_manager()
                    except Exception as e:
                        logger.error(f"[browser] Failed to initialize local proxy manager: {e}")
                        proxy_manager = None

                    if proxy_manager is not None:
                        for upstream_proxy in auth_proxies:
                            try:
                                local_proxy = proxy_manager.get_local_proxy(upstream_proxy)
                                forwarded_auth_proxies.append(local_proxy)
                            except Exception as e:
                                logger.warning(
                                    f"[browser] Failed to start local proxy forwarder for auth proxy "
                                    f"{upstream_proxy}: {e}"
                                )

                    browser_proxies = [*non_auth_proxies, *forwarded_auth_proxies]
                    if browser_proxies:
                        logger.info(
                            f"[browser] Using {len(browser_proxies)} browser proxies "
                            f"({len(non_auth_proxies)} non-auth + {len(forwarded_auth_proxies)} forwarded auth)"
                        )
                    else:
                        msg = "[browser] No usable proxies after auth-forwarder setup."
                        if args.proxy_only:
                            # Fail fast with non-zero exit code so callers can surface the real reason.
                            logger.error(f"{msg} proxy-only requested.")
                            print(f"{msg}", file=sys.stderr)
                            sys.exit(2)
                        # Preserve legacy behavior for non proxy-only mode.
                        logger.warning(f"{msg} Falling back to DIRECT browser mode (no proxy).")
                        browser_proxies = None
            else:
                browser_proxies = non_auth_proxies if non_auth_proxies else None
                if browser_proxies:
                    logger.info(f"[browser] Using {len(browser_proxies)} non-authenticated proxies")

        try:
            scan_all_browser(
                nav_params=params,
                store_id=store_id,
                multi_store_ids=MULTI_STORE_IDS,
                output_file=OUTPUT_FILE,
                clearance_file=CLEARANCE_FILE,
                proxies=browser_proxies,
                num_browsers=args.multi_browser,
                batch_size=20,  # Moderate batch size; mini-batching handled inside worker
                debug=args.debug,
                use_nodriver=use_nodriver,
            )
        except BrowserBlockedError as e:
            # Distinct from a crash: the run was rejected, so it proves nothing
            # about this store's clearance stock. Same contract as the API path.
            logger.error("[browser] Browser scan blocked: %s", e)
            if _proxy_manager is not None:
                _proxy_manager.cleanup()
            sys.exit(EXIT_ALL_BLOCKED)
        except Exception as e:
            logger.error(f"[browser] Browser scan failed: {e}")
            sys.exit(2)
        finally:
            # Ensure local proxy forwarders are always stopped at end of browser mode.
            if _proxy_manager is not None:
                _proxy_manager.cleanup()
        logger.info(f"Done. Results in {OUTPUT_FILE} ; clearance signals in {CLEARANCE_FILE}")
        return

    async def _run():
        global sem
        sem = asyncio.Semaphore(ASYNC_CONCURRENCY)
        filtered = await validate_proxies(proxies, store_id=store_id, multi_store_ids=MULTI_STORE_IDS)

        # How many routes validation actually vouched for. Captured before the
        # salvage branch below, which can put unproven proxies back and make
        # len(filtered) report 10 when the true answer is 0.
        validated_healthy = len(filtered)

        # `proxies and not filtered` can only happen when validation really ran
        # (it returns the list untouched when disabled) and rejected every
        # route. That is the expected outcome for a cheap datacenter pool:
        # measured against this gateway, 9 of 10 such proxies answer 206
        # GenericError or 403 on every request, while the identical headers
        # succeed direct. The block is on the IP, not on the declared browser
        # identity -- which is the *other* 206 cause, documented in
        # ARCHITECTURE.md.
        pool_condemned = bool(proxies) and not filtered

        # Does the scan have a direct route to fall back on?
        #
        # proxy-only degrades rather than aborts, because aborting means
        # /getdeals reports "No Clearance Items Found" and charges the user a
        # weekly quota slot for a scan that never had a usable route. Set
        # PROXY_ONLY_STRICT=1 where never touching the host IP matters more
        # than completing the scan.
        allow_direct_effective = allow_direct
        if args.proxy_only and validated_healthy < PROXY_ONLY_MIN_HEALTHY:
            if PROXY_ONLY_STRICT:
                logger.error(
                    "proxy-only requested but only %d healthy proxy route(s) after validation "
                    "(need %d); aborting because PROXY_ONLY_STRICT=1.",
                    validated_healthy, PROXY_ONLY_MIN_HEALTHY,
                )
                return
            logger.warning(
                "proxy-only requested but only %d healthy proxy route(s) after validation "
                "(need %d); enabling DIRECT so the scan can complete. "
                "Set PROXY_ONLY_STRICT=1 to abort instead.",
                validated_healthy, PROXY_ONLY_MIN_HEALTHY,
            )
            allow_direct_effective = True

        if pool_condemned:
            if allow_direct_effective:
                # Keeping the condemned proxies here looks harmless and is not.
                # DIRECT is fallback-only by default (DIRECT_FALLBACK_ONLY), so
                # it is chosen only when no proxy route is *ready* -- and a
                # freshly-loaded dead proxy is "ready" until it has failed and
                # been cooled down. Every request therefore spends its retries
                # on routes already proven dead and never reaches the one route
                # known to work. Observed directly: 2/2 first pages failed with
                # DIRECT sitting idle in the pool.
                logger.warning(
                    "Every proxy failed validation; running DIRECT-only rather than retrying "
                    "%d routes already proven dead.",
                    len(proxies),
                )
                filtered = []
            else:
                # No direct route to fall back on, so an unproven pool still
                # beats no pool -- validation itself can be misconfigured (a bad
                # PROXY_VALIDATE_NAVPARAM, or a store with no rows for it).
                logger.warning(
                    "Proxy validation kept 0 routes and DIRECT is disabled; "
                    "keeping the original proxy list to continue scanning."
                )
                filtered = proxies

        pool = ProxyPool(proxies=filtered, allow_direct_fallback=allow_direct_effective)

        try:
            await scan_all(
                nav_params=params,
                store_id=store_id,
                multi_store_ids=MULTI_STORE_IDS,
                output_file=OUTPUT_FILE,
                clearance_file=CLEARANCE_FILE,
                pool=pool,
            )
        finally:
            await _close_httpx_clients()
            await _close_cffi_sessions()

    asyncio.run(_run())

    logger.info(f"Done. Results in {OUTPUT_FILE} ; clearance signals in {CLEARANCE_FILE}")

    if SCAN_ALL_FIRST_PAGES_FAILED:
        # Distinct from 0 so the caller can retry through the browser instead of
        # telling the user this store has no clearance items.
        logger.error(
            "Exiting %d: every first-page request was rejected, so this run proves "
            "nothing about the store's clearance stock.",
            EXIT_ALL_BLOCKED,
        )
        sys.exit(EXIT_ALL_BLOCKED)


if __name__ == "__main__":
    main()
