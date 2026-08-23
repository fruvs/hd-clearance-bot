import os
import json
import sqlite3

import itemscan_cache
import uuid
import hmac
import secrets
import hashlib
import ipaddress
import time
from datetime import datetime, timedelta
from collections import defaultdict, deque
from urllib.parse import quote, urlparse
from werkzeug.exceptions import HTTPException
# Do not hard-require the bot at import time; the web app should still work
# for scanning/UI even if the Discord bot module isn't available in this env.
try:
    from bot import bot  # type: ignore
except Exception:
    try:
        from bot import bot  # type: ignore
    except Exception:
        bot = None
from flask import (
    Flask, render_template, request, redirect, url_for,
    session, jsonify, send_from_directory, abort, flash, g, Response, has_request_context, has_app_context
)
import asyncio
from asyncio import run_coroutine_threadsafe
from discord import Permissions              
from flask_compress import Compress
import requests
from dotenv import load_dotenv
try:
    from homedepotdeal import compute_state_slug_and_table, STATE_TABLE_IDS, build_code_to_slug  # type: ignore
except Exception:
    compute_state_slug_and_table = None
    STATE_TABLE_IDS = {}
    build_code_to_slug = None
try:
    # The third-party clearance feed behind /deals. Not shipped here; see the
    # docstring on fetch_wdtable_data below.
    from deals_feed import fetch_wdtable_data as _fetch_wdtable_data_impl  # type: ignore
except Exception:
    _fetch_wdtable_data_impl = None
import logging
from logging.handlers import RotatingFileHandler
import re
import threading
from werkzeug.serving import ThreadedWSGIServer, make_server, WSGIRequestHandler
# from bot import pending_requests, active_getdeals, run_price_drop_scan, auto_deals_task, auto_deals_loop, bot
from typing import Optional
import sys
from flask import Blueprint
from utils import (
    cleanup_runtime_artifacts,
    make_runtime_file_path,
    run_managed_subprocess,
)
from browser_capacity import BrowserCapacityManager, command_requested_browsers, with_multi_browser
# This module otherwise re-reads every setting from the environment itself
# rather than importing config, which is how bot.py and flask_app.py ended up
# with different defaults for the same variable. Settings that both processes
# depend on belong in config so they cannot drift apart.
from config import SCANALL_ENABLED_DEFAULT

# ─── Load ENV ────────────────────────────────────────────────────────────
load_dotenv()

FLASK_SECRET_KEY = os.getenv("FLASK_SECRET_KEY")
if not FLASK_SECRET_KEY:
    print("ERROR: FLASK_SECRET_KEY environment variable is required", file=sys.stderr)
    sys.exit(1)

TOKEN                      = os.getenv("TOKEN")
PORT                       = os.getenv("PORT", "5000")
BASE_URL                   = os.getenv("BASE_URL", "")
DISCORD_CLIENT_ID          = os.getenv("DISCORD_CLIENT_ID", "")
DISCORD_CLIENT_SECRET      = os.getenv("DISCORD_CLIENT_SECRET", "")
DISCORD_REDIRECT_URI       = os.getenv("DISCORD_REDIRECT_URI", "")
DISCORD_API_BASE           = "https://discord.com/api"

# Comma-separated role IDs
ADMIN                      = os.getenv("ADMIN", "")
BASEACCESSROLEID           = os.getenv("BASEACCESSROLEID", "")
STATEACCESSROLEID          = os.getenv("STATEACCESSROLEID", "")
NATIONALACCESSROLEID       = os.getenv("NATIONALACCESSROLEID", "")
GUILD_IDS                  = [g.strip() for g in os.getenv("GUILD_IDS", "").split(",") if g.strip()]

# Iteminfo quotas
Basic_ITEMINFO_COOLDOWN           = int(os.getenv("Basic_ITEMINFO_COOLDOWN", "10"))
Basic_ITEMINFO_STATE_DAILY_LIMIT  = int(os.getenv("Basic_ITEMINFO_STATE_DAILY_LIMIT", "1"))
Basic_ITEMINFO_SCANALL_DAILY_LIMIT= int(os.getenv("Basic_ITEMINFO_SCANALL_DAILY_LIMIT", "1"))
state_ITEMINFO_COOLDOWN           = int(os.getenv("state_ITEMINFO_COOLDOWN", "10"))
state_ITEMINFO_STATE_WEEKLY_LIMIT = int(os.getenv("state_ITEMINFO_STATE_WEEKLY_LIMIT", "-1"))
state_ITEMINFO_SCANALL_WEEKLY_LIMIT = int(os.getenv("state_ITEMINFO_SCANALL_WEEKLY_LIMIT", "-1"))
National_ITEMINFO_COOLDOWN         = int(os.getenv("National_ITEMINFO_COOLDOWN", "10"))
National_ITEMINFO_STATE_WEEKLY_LIMIT   = int(os.getenv("National_ITEMINFO_STATE_WEEKLY_LIMIT", "-1"))
National_ITEMINFO_SCANALL_WEEKLY_LIMIT = int(os.getenv("National_ITEMINFO_SCANALL_WEEKLY_LIMIT", "-1"))
ITEMINFO_WEB_STATE_TIMEOUT_SECS = max(
    300,
    int(os.getenv("ITEMINFO_WEB_STATE_TIMEOUT_SECS", os.getenv("ITEMINFO_STATE_TIMEOUT_SECS", "900"))),
)
ITEMINFO_WEB_SCANALL_TIMEOUT_SECS = max(
    ITEMINFO_WEB_STATE_TIMEOUT_SECS,
    int(os.getenv("ITEMINFO_WEB_SCANALL_TIMEOUT_SECS", os.getenv("ITEMINFO_SCANALL_TIMEOUT_SECS", "1500"))),
)


def _web_iteminfo_timeout_secs(*, scan_all: bool, state: str | None) -> int:
    if scan_all:
        return ITEMINFO_WEB_SCANALL_TIMEOUT_SECS
    if state:
        return ITEMINFO_WEB_STATE_TIMEOUT_SECS
    return int(os.getenv("ITEMINFO_WEB_TIMEOUT_SECS", "120"))

# ─── Helpers to parse role‐ID ENV into sets ───────────────────────────────
def parse_roles(env_val: str) -> set:
    return {r.strip() for r in env_val.split(",") if r.strip()}

admin_ids      = parse_roles(ADMIN)
base_roles     = parse_roles(BASEACCESSROLEID)
state_roles    = parse_roles(STATEACCESSROLEID)
national_roles = parse_roles(NATIONALACCESSROLEID)

# ─── Paths & Flask setup ─────────────────────────────────────────────────
BASE_DIR     = os.path.dirname(__file__)
TEMPLATES_DIR= os.path.join(BASE_DIR, "templates")
OUTPUT_DIR   = os.path.join(BASE_DIR, "output_files")
DB_PATH      = os.path.join(BASE_DIR, "watchlist.db")

os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(TEMPLATES_DIR, exist_ok=True)

app = Flask(__name__, static_folder="static", template_folder="templates")
app.secret_key = FLASK_SECRET_KEY
_session_cookie_name = os.getenv("SESSION_COOKIE_NAME", "__Host-clearance_session")
_session_cookie_domain = (os.getenv("SESSION_COOKIE_DOMAIN", "") or "").strip()
if _session_cookie_domain and _session_cookie_name.startswith("__Host-"):
    # __Host- cookies cannot be used with Domain=; downgrade prefix when
    # sharing sessions across clearancescout.com + www.clearancescout.com.
    _session_cookie_name = "__Secure-" + _session_cookie_name[len("__Host-"):]
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SECURE=True,
    SESSION_COOKIE_SAMESITE='Lax',
    SESSION_COOKIE_NAME=_session_cookie_name,
    SESSION_COOKIE_DOMAIN=(_session_cookie_domain or None),
    SESSION_REFRESH_EACH_REQUEST=True,
    PERMANENT_SESSION_LIFETIME=timedelta(hours=int(os.getenv("SESSION_COOKIE_LIFETIME_HOURS", "168"))),
)


Compress(app)

# ─── Security / Traffic Guardrails ───────────────────────────────────────
SECURITY_ENABLE_IP_GUARD = os.getenv("SECURITY_ENABLE_IP_GUARD", "1").lower() in ("1", "true", "yes")
SECURITY_ENABLE_UA_GUARD = os.getenv("SECURITY_ENABLE_UA_GUARD", "1").lower() in ("1", "true", "yes")
SECURITY_REQ_PER_10S = int(os.getenv("SECURITY_REQ_PER_10S", "120"))
SECURITY_REQ_PER_60S = int(os.getenv("SECURITY_REQ_PER_60S", "600"))
SECURITY_BAD_EVENT_LIMIT = int(os.getenv("SECURITY_BAD_EVENT_LIMIT", "20"))
SECURITY_TEMP_BLOCK_SECS = int(os.getenv("SECURITY_TEMP_BLOCK_SECS", "900"))
SECURITY_SESSION_BINDING = os.getenv("SECURITY_SESSION_BINDING", "1").lower() in ("1", "true", "yes")
SECURITY_SESSION_MAX_AGE_SECS = int(os.getenv("SECURITY_SESSION_MAX_AGE_SECS", "604800"))
SECURITY_SESSION_ROLLING_REFRESH = os.getenv("SECURITY_SESSION_ROLLING_REFRESH", "1").lower() in ("1", "true", "yes")
SECURITY_SESSION_REFRESH_INTERVAL_SECS = int(os.getenv("SECURITY_SESSION_REFRESH_INTERVAL_SECS", "300"))
SECURITY_CSP_ENABLED = os.getenv("SECURITY_CSP_ENABLED", "1").lower() in ("1", "true", "yes")
ADMIN_API_NONCE_TTL_SECS = int(os.getenv("ADMIN_API_NONCE_TTL_SECS", "20"))
SECURITY_STATE_TTL_SECS = int(os.getenv("SECURITY_STATE_TTL_SECS", "900"))
SECURITY_STATE_MAX_IPS = int(os.getenv("SECURITY_STATE_MAX_IPS", "50000"))
SECURITY_BLOCKLIST_FILES = [
    os.path.join(BASE_DIR, "security", "blocked_ips.txt"),
    os.path.join(BASE_DIR, "security", "known_bad_ips.txt"),
]
if os.getenv("SECURITY_BLOCKLIST_PATH"):
    SECURITY_BLOCKLIST_FILES.append(os.getenv("SECURITY_BLOCKLIST_PATH", ""))

_security_lock = threading.Lock()
_ip_requests_10s: dict[str, deque] = defaultdict(deque)
_ip_requests_60s: dict[str, deque] = defaultdict(deque)
_ip_bad_events: dict[str, deque] = defaultdict(deque)
_ip_temp_blocked_until: dict[str, float] = {}
_ip_static_blocks_refresh_at = 0.0
_ip_static_exact: set[str] = set()
_ip_static_networks: list[ipaddress._BaseNetwork] = []  # type: ignore[attr-defined]
_security_state_last_gc = 0.0
_admin_api_nonce_lock = threading.Lock()
_admin_api_nonces: dict[str, tuple[float, str, str]] = {}

SUSPICIOUS_PATH_MARKERS = (
    "/.env",
    "/wp-admin",
    "/wp-login",
    "/phpmyadmin",
    "/cgi-bin",
    "/phpunit",
    "/vendor/phpunit",
    "/boaform",
    "/autodiscover",
    "/_ignition",
    "/.git/",
    "eval-stdin.php",
    "php://",
    "auto_prepend_file",
    "allow_url_include",
    "../",
    "%2e%2e",
)

SUSPICIOUS_UA_MARKERS = (
    "sqlmap",
    "masscan",
    "nmap",
    "zgrab",
    "nikto",
    "acunetix",
    "dirbuster",
    "gobuster",
    "wpscan",
)

HEALTHCHECK_PATHS = frozenset(("/health", "/ping", "/ready"))


def _is_tls_probe_noise(message: str) -> bool:
    """
    Filter noisy malformed-request logs generated when TLS handshakes hit
    a plain HTTP socket (common with scanners/proxies).
    """
    if not message:
        return False
    lower = message.lower()
    return (
        "bad request version" in lower
        or "bad http/0.9 request type" in lower
        or "bad request syntax" in lower
        or "invalid http version" in lower
        or "request timed out" in lower
    )


# Networks whose forwarded-IP headers we believe. Empty means "believe anyone",
# which is what this did unconditionally.
#
# CF-Connecting-IP and X-Forwarded-For are just request headers: anything that
# can reach the port can set them. Since docker-compose publishes the port
# directly, a client that bypasses Cloudflare can put a different address in
# that header on every request and walk straight through both the rate limiter
# and the IP blocklist -- or pin the header to someone else's address and get
# *them* blocked.
#
# Setting this to your edge's ranges closes that. Cloudflare publishes theirs at
# https://www.cloudflare.com/ips/ , e.g.
#
#     TRUSTED_PROXY_CIDRS=173.245.48.0/20,103.21.244.0/22,...
#
# The default stays permissive on purpose: turning it on blind, in a deployment
# that really is behind a proxy, would collapse every visitor onto the edge's
# own address and rate-limit the whole site at once. _warn_if_proxy_trust_is_open
# says so at startup instead of failing closed.
def _parse_trusted_proxies(raw: str):
    networks = []
    for token in (raw or "").replace(" ", "").split(","):
        if not token:
            continue
        try:
            networks.append(ipaddress.ip_network(token, strict=False))
        except ValueError:
            app.logger.warning("[SECURITY] ignoring malformed TRUSTED_PROXY_CIDRS entry %r", token)
    return networks


TRUSTED_PROXY_NETWORKS = _parse_trusted_proxies(os.getenv("TRUSTED_PROXY_CIDRS", ""))


def _peer_is_trusted_proxy() -> bool:
    """Is the immediate peer allowed to tell us who the real client is?"""
    if not TRUSTED_PROXY_NETWORKS:
        return True  # permissive default; see the note above
    try:
        peer = ipaddress.ip_address(request.remote_addr or "")
    except ValueError:
        return False
    return any(peer in network for network in TRUSTED_PROXY_NETWORKS)


def _get_client_ip() -> str:
    candidates = [request.remote_addr or ""]
    if _peer_is_trusted_proxy():
        candidates = [
            request.headers.get("CF-Connecting-IP", ""),
            request.headers.get("True-Client-IP", ""),
            (
                request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
                if request.headers.get("X-Forwarded-For")
                else ""
            ),
            request.remote_addr or "",
        ]
    for candidate in candidates:
        try:
            if candidate:
                ipaddress.ip_address(candidate)
                return candidate
        except ValueError:
            continue
    return "0.0.0.0"


def _ip_prefix_token(ip_str: str) -> str:
    try:
        ip_obj = ipaddress.ip_address(ip_str)
    except ValueError:
        return ip_str
    if isinstance(ip_obj, ipaddress.IPv4Address):
        parts = ip_str.split(".")
        return ".".join(parts[:3]) + ".0/24"
    exploded = ip_obj.exploded.split(":")
    return ":".join(exploded[:4]) + "::/64"


def _session_binding_fingerprint() -> str:
    ua = (request.headers.get("User-Agent") or "").strip()
    ip_tok = _ip_prefix_token(_get_client_ip())
    raw = f"{ua}|{ip_tok}"
    return hashlib.sha256(raw.encode("utf-8", "ignore")).hexdigest()


def _prune_ip_security_state(now: float) -> None:
    """Bound long-lived per-IP security maps to prevent unbounded memory growth."""
    global _security_state_last_gc
    if (now - _security_state_last_gc) < 60.0:
        return
    _security_state_last_gc = now
    ttl_cutoff = now - float(max(60, SECURITY_STATE_TTL_SECS))

    def _prune_deque_map(store: dict[str, deque]) -> None:
        stale = [ip for ip, dq in store.items() if (not dq) or (dq[-1] < ttl_cutoff)]
        for ip in stale:
            store.pop(ip, None)
        overflow = len(store) - max(1, SECURITY_STATE_MAX_IPS)
        if overflow > 0:
            oldest = sorted(store.items(), key=lambda kv: kv[1][-1] if kv[1] else 0.0)[:overflow]
            for ip, _ in oldest:
                store.pop(ip, None)

    _prune_deque_map(_ip_requests_10s)
    _prune_deque_map(_ip_requests_60s)
    _prune_deque_map(_ip_bad_events)

    expired_blocks = [ip for ip, blocked_until in _ip_temp_blocked_until.items() if blocked_until <= now]
    for ip in expired_blocks:
        _ip_temp_blocked_until.pop(ip, None)
    overflow = len(_ip_temp_blocked_until) - max(1, SECURITY_STATE_MAX_IPS)
    if overflow > 0:
        oldest_blocks = sorted(_ip_temp_blocked_until.items(), key=lambda kv: kv[1])[:overflow]
        for ip, _ in oldest_blocks:
            _ip_temp_blocked_until.pop(ip, None)


def _parse_ip_entry(entry: str):
    text = entry.strip()
    if not text or text.startswith("#"):
        return None
    try:
        if "/" in text:
            return ("net", ipaddress.ip_network(text, strict=False))
        ipaddress.ip_address(text)
        return ("ip", text)
    except ValueError:
        return None


def _refresh_static_ip_blocks(force: bool = False) -> None:
    global _ip_static_blocks_refresh_at, _ip_static_exact, _ip_static_networks
    now = time.time()
    if (not force) and now < _ip_static_blocks_refresh_at:
        return

    next_exact: set[str] = set()
    next_nets: list[ipaddress._BaseNetwork] = []  # type: ignore[attr-defined]
    configured = [s.strip() for s in os.getenv("BLOCKED_IPS", "").split(",") if s.strip()]
    entries = configured[:]
    for path in SECURITY_BLOCKLIST_FILES:
        if not path:
            continue
        try:
            if os.path.exists(path):
                with open(path, "r", encoding="utf-8", errors="ignore") as fh:
                    entries.extend(fh.readlines())
        except Exception:
            continue
    for item in entries:
        parsed = _parse_ip_entry(item)
        if not parsed:
            continue
        kind, value = parsed
        if kind == "ip":
            next_exact.add(value)
        else:
            next_nets.append(value)

    with _security_lock:
        _ip_static_exact = next_exact
        _ip_static_networks = next_nets
        _ip_static_blocks_refresh_at = now + 60.0


def _is_ip_in_static_blocklist(ip_str: str) -> bool:
    _refresh_static_ip_blocks()
    try:
        ip_obj = ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    with _security_lock:
        if ip_str in _ip_static_exact:
            return True
        return any(ip_obj in net for net in _ip_static_networks)


def _is_ip_in_db_blocklist(ip_str: str) -> bool:
    try:
        ip_obj = ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    rows = get_db().execute("SELECT ip_or_cidr FROM ip_blocklist").fetchall()
    for row in rows:
        raw = (row["ip_or_cidr"] or "").strip()
        parsed = _parse_ip_entry(raw)
        if not parsed:
            continue
        kind, value = parsed
        if kind == "ip" and value == ip_str:
            return True
        if kind == "net" and ip_obj in value:
            return True
    return False


def _security_mark_bad_event(ip_str: str, reason: str) -> None:
    now = time.time()
    with _security_lock:
        dq = _ip_bad_events[ip_str]
        dq.append(now)
        cutoff = now - 600.0
        while dq and dq[0] < cutoff:
            dq.popleft()
        already_blocked_until = _ip_temp_blocked_until.get(ip_str, 0.0)
        if len(dq) >= SECURITY_BAD_EVENT_LIMIT and already_blocked_until <= now:
            _ip_temp_blocked_until[ip_str] = now + float(SECURITY_TEMP_BLOCK_SECS)
            app.logger.warning("[SECURITY] Auto-blocked IP %s for %ss (reason=%s)", ip_str, SECURITY_TEMP_BLOCK_SECS, reason)


def _ua_is_suspicious() -> bool:
    ua = (request.headers.get("User-Agent") or "").lower()
    if not ua:
        return True
    return any(marker in ua for marker in SUSPICIOUS_UA_MARKERS)


def _path_is_suspicious(path: str) -> bool:
    lowered = (path or "").lower()
    return any(marker in lowered for marker in SUSPICIOUS_PATH_MARKERS)


def _request_target_is_suspicious() -> bool:
    target_parts = [
        request.path or "",
        request.full_path or "",
        request.query_string.decode("utf-8", "ignore") if request.query_string else "",
    ]
    return any(_path_is_suspicious(part) for part in target_parts if part)


class QuietWSGIRequestHandler(WSGIRequestHandler):
    # Werkzeug reads this before setup() builds request streams; setting it here
    # prevents slow/stalled clients from holding accepted sockets indefinitely.
    timeout = max(5.0, float(os.getenv("WEB_CLIENT_SOCKET_TIMEOUT_SECS", "10")))

    def setup(self):
        super().setup()
        # Keep the timeout explicit on the wrapped socket as well.
        try:
            self.connection.settimeout(self.timeout)
        except Exception:
            pass

    def log(self, type, message, *args):
        rendered = message % args if args else str(message)
        if _is_tls_probe_noise(rendered):
            return
        lowered = rendered.lower()
        if (
            " /.env " in lowered
            or " /.env?" in lowered
            or " /.evn " in lowered
            or " /.evn?" in lowered
        ) and "decoy not real env" not in lowered:
            rendered = f"{rendered} DECOY NOT REAL ENV"
            super().log(type, "%s", rendered)
            return
        super().log(type, message, *args)

# ─── Health Check Endpoint (for Cloudflare/load balancers) ─────────────────
# This MUST be fast and never block - Cloudflare times out after ~100 seconds
@app.route("/health")
def health_check():
    """Fast health check for Cloudflare and load balancers."""
    return "OK", 200

@app.route("/ping")
def ping():
    """Alternative health check endpoint."""
    return jsonify(status="ok", timestamp=time.time()), 200


@app.route("/ready")
def readiness_check():
    with _scan_results_lock:
        queued_jobs = sum(1 for v in _scan_results.values() if v.get("status") in ("queued", "running"))
    return jsonify(status="ready", queued_jobs=queued_jobs), 200

# ─── Background Task Queue for Long-Running Scans ──────────────────────────
# This prevents blocking Flask workers during scans
from concurrent.futures import ThreadPoolExecutor

_scan_executor = ThreadPoolExecutor(
    max_workers=max(2, int(os.getenv("ITEMINFO_WEB_WORKERS", "8"))),
    thread_name_prefix="scan_worker",
)
_web_capacity_manager = BrowserCapacityManager()
_web_capacity_manager.start()
_scan_results: dict[str, dict] = {}
_scan_results_lock = threading.Lock()
_SCAN_RESULT_TTL = max(60, int(os.getenv("ITEMINFO_WEB_RESULT_TTL_SECS", "600")))
_SCAN_RESULT_MAX_ENTRIES = max(20, int(os.getenv("ITEMINFO_WEB_RESULT_MAX_ENTRIES", "300")))
_SCAN_RESULT_CONSUMED_TTL = max(10, int(os.getenv("ITEMINFO_WEB_RESULT_CONSUMED_TTL_SECS", "30")))
_ITEMINFO_WEB_MAX_JSONL_BYTES = max(
    1_048_576,
    int(os.getenv("ITEMINFO_WEB_MAX_JSONL_BYTES", str(20 * 1024 * 1024))),
)
_ITEMINFO_WEB_MAX_ROWS = max(100, int(os.getenv("ITEMINFO_WEB_MAX_ROWS", "15000")))

def _cleanup_old_scan_results():
    """Remove stale/consumed scan results and cap in-memory job state."""
    now = time.time()
    with _scan_results_lock:
        expired = []
        for k, v in _scan_results.items():
            consumed_ts = v.get("result_consumed_at")
            if consumed_ts:
                try:
                    consumed_age = now - float(consumed_ts)
                except Exception:
                    consumed_age = _SCAN_RESULT_CONSUMED_TTL + 1
                if consumed_age > _SCAN_RESULT_CONSUMED_TTL:
                    expired.append(k)
                    continue
            ts = v.get("completed_at") or v.get("started_at") or v.get("queued_at") or 0
            try:
                age = now - float(ts)
            except Exception:
                age = _SCAN_RESULT_TTL + 1
            if age > _SCAN_RESULT_TTL:
                expired.append(k)
        for k in expired:
            del _scan_results[k]
        overflow = len(_scan_results) - _SCAN_RESULT_MAX_ENTRIES
        if overflow > 0:
            oldest = sorted(
                _scan_results.items(),
                key=lambda kv: float(
                    kv[1].get("completed_at")
                    or kv[1].get("started_at")
                    or kv[1].get("queued_at")
                    or 0
                ),
            )[:overflow]
            for job_id, _ in oldest:
                _scan_results.pop(job_id, None)

def _set_scan_job(job_id: str, **updates) -> None:
    with _scan_results_lock:
        row = _scan_results.get(job_id, {})
        row.update(updates)
        _scan_results[job_id] = row


def _on_scan_future_done(job_id: str, uid: str, fut) -> None:
    """
    Last-resort guard: if a worker future crashes unexpectedly, fail only that job.
    This prevents one bad scan from taking down availability for everyone.
    """
    try:
        exc = fut.exception()
    except Exception as e:
        app.logger.exception("[ITEMINFO_WEB] could not inspect future for job %s: %s", job_id, e)
        return
    if exc is None:
        return

    app.logger.exception("[ITEMINFO_WEB] worker crashed for job %s", job_id, exc_info=(type(exc), exc, exc.__traceback__))
    with _scan_results_lock:
        existing = _scan_results.get(job_id, {})
        status = existing.get("status")
    if status in (None, "queued", "running"):
        _set_scan_job(
            job_id,
            status="failed",
            error="Scan worker crashed unexpectedly.",
            completed_at=time.time(),
        )
    release_scan_lock(uid)

# ─── Upstream Auth API (path-proxy) ───────────────────────────────────────
# Any request to /auth/* will be proxied to this upstream. Run your FastAPI
# server on localhost:8010 and keep this app as your single public endpoint.
AUTH_UPSTREAM = os.getenv("AUTH_UPSTREAM", "http://127.0.0.1:8010").rstrip("/")
AUTH_PROXY_TIMEOUT_SECS = max(2.0, float(os.getenv("AUTH_PROXY_TIMEOUT_SECS", "8")))
AUTH_PROXY_CONNECT_TIMEOUT_SECS = max(
    1.0,
    min(
        AUTH_PROXY_TIMEOUT_SECS,
        float(os.getenv("AUTH_PROXY_CONNECT_TIMEOUT_SECS", "3")),
    ),
)
AUTH_PROXY_MAX_INFLIGHT = max(1, int(os.getenv("AUTH_PROXY_MAX_INFLIGHT", "360")))
AUTH_PROXY_ACQUIRE_TIMEOUT_SECS = max(0.1, float(os.getenv("AUTH_PROXY_ACQUIRE_TIMEOUT_SECS", "1.5")))
AUTH_PROXY_UNHEALTHY_RETRY_SECS = max(
    1.0, float(os.getenv("AUTH_PROXY_UNHEALTHY_RETRY_SECS", "30"))
)
_auth_proxy_inflight = threading.BoundedSemaphore(AUTH_PROXY_MAX_INFLIGHT)
_auth_proxy_health_lock = threading.Lock()
_auth_proxy_unhealthy_until = 0.0
_auth_proxy_last_error = ""

auth_proxy_bp = Blueprint("auth_proxy", __name__)

_HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade"
}


def _get_auth_upstream_cooldown_error() -> str | None:
    with _auth_proxy_health_lock:
        if time.time() < _auth_proxy_unhealthy_until:
            return _auth_proxy_last_error or "auth upstream unavailable"
        return None


def _mark_auth_upstream_unhealthy(error_message: str) -> None:
    global _auth_proxy_unhealthy_until, _auth_proxy_last_error
    normalized = (error_message or "auth upstream unavailable").strip()
    now = time.time()
    with _auth_proxy_health_lock:
        was_healthy = now >= _auth_proxy_unhealthy_until
        changed_error = normalized != _auth_proxy_last_error
        _auth_proxy_unhealthy_until = now + AUTH_PROXY_UNHEALTHY_RETRY_SECS
        _auth_proxy_last_error = normalized
    if was_healthy or changed_error:
        app.logger.error(
            "[AUTH_PROXY] upstream unavailable; failing fast for %.1fs: %s",
            AUTH_PROXY_UNHEALTHY_RETRY_SECS,
            normalized,
        )


def _mark_auth_upstream_healthy() -> None:
    global _auth_proxy_unhealthy_until, _auth_proxy_last_error
    with _auth_proxy_health_lock:
        recovered = _auth_proxy_unhealthy_until > 0
        last_error = _auth_proxy_last_error
        _auth_proxy_unhealthy_until = 0.0
        _auth_proxy_last_error = ""
    if recovered:
        app.logger.info("[AUTH_PROXY] upstream recovered after outage: %s", last_error)


@auth_proxy_bp.route("/auth", defaults={"path": ""}, methods=[
    "GET","POST","PUT","PATCH","DELETE","OPTIONS","HEAD"
])
@auth_proxy_bp.route("/auth/<path:path>", methods=[
    "GET","POST","PUT","PATCH","DELETE","OPTIONS","HEAD"
])
def proxy_auth(path: str):
    import requests

    cooldown_error = _get_auth_upstream_cooldown_error()
    if cooldown_error:
        response = jsonify(error="auth upstream unavailable")
        response.status_code = 503
        response.headers["Retry-After"] = str(max(1, int(AUTH_PROXY_UNHEALTHY_RETRY_SECS)))
        return response

    upstream_url = f"{AUTH_UPSTREAM}/auth/{path}" if path else f"{AUTH_UPSTREAM}/auth"

    # Copy query params (supports multi-values)
    params = [(k, v) for k in request.args for v in request.args.getlist(k)]

    # Copy headers, remove hop-by-hop and override Host
    headers = {k: v for k, v in request.headers if k.lower() not in _HOP_BY_HOP}
    headers["Host"] = upstream_url.split("//", 1)[-1].split("/", 1)[0]
    # Add forward headers
    xff = headers.get("X-Forwarded-For")
    headers["X-Forwarded-For"] = f"{xff}, {request.remote_addr}" if xff else request.remote_addr
    headers["X-Forwarded-Proto"] = request.scheme

    # Read the client body before acquiring the upstream slot so slow/malformed
    # uploads cannot exhaust the auth proxy limiter.
    data = request.get_data() if request.method in {"POST","PUT","PATCH"} else None

    if not _auth_proxy_inflight.acquire(timeout=AUTH_PROXY_ACQUIRE_TIMEOUT_SECS):
        app.logger.warning(
            "[AUTH_PROXY] inflight limit reached max=%s method=%s path=/auth/%s",
            AUTH_PROXY_MAX_INFLIGHT,
            request.method,
            path,
        )
        response = jsonify(error="auth upstream busy")
        response.status_code = 503
        response.headers["Retry-After"] = "1"
        return response

    try:
        try:
            resp = requests.request(
                method=request.method,
                url=upstream_url,
                params=params,
                headers=headers,
                data=data,
                cookies=request.cookies,
                allow_redirects=False,
                timeout=(AUTH_PROXY_CONNECT_TIMEOUT_SECS, AUTH_PROXY_TIMEOUT_SECS),
            )
        except requests.RequestException as e:
            _mark_auth_upstream_unhealthy(str(e))
            response = jsonify(error="auth upstream unavailable")
            response.status_code = 503
            response.headers["Retry-After"] = str(max(1, int(AUTH_PROXY_UNHEALTHY_RETRY_SECS)))
            return response

        _mark_auth_upstream_healthy()

        # Filter upstream response headers
        resp_headers = [(k, v) for k, v in resp.headers.items() if k.lower() not in _HOP_BY_HOP]

        return Response(resp.content, status=resp.status_code, headers=resp_headers)
    finally:
        _auth_proxy_inflight.release()

# Register early so it wins over the catch-all route below.
app.register_blueprint(auth_proxy_bp)

# ─── Per-user scan lock (server-side guard) ─────────────────────────────
SCAN_LOCK_TTL = int(os.getenv("SCAN_LOCK_TTL", "300"))  # seconds
_scans_in_progress: dict[str, float] = {}
_scan_lock = threading.Lock()

def acquire_scan_lock(uid: str) -> bool:
    """Return False if a non-stale scan for this user is already running."""
    now = time.time()
    with _scan_lock:
        # purge stale
        stale = [u for u, t in _scans_in_progress.items() if now - t > SCAN_LOCK_TTL]
        for u in stale:
            _scans_in_progress.pop(u, None)
        if uid in _scans_in_progress:
            return False
        _scans_in_progress[uid] = now
        return True

def release_scan_lock(uid: str) -> None:
    with _scan_lock:
        _scans_in_progress.pop(uid, None)

pending_requests: asyncio.Queue  
active_getdeals: set[str] = set()  
# auto_deals_task was a bare annotation that was never assigned: reading it
# would have raised NameError, and the admin routes that referenced it are
# commented out below. Auto-deals now lives in bot.auto_deals_loop, started at
# boot when AUTO_DEALS_ENABLED is set, so there is no task handle to hold here.

# ─── Logging to file ─────────────────────────────────────────────────────
handler = RotatingFileHandler(
    os.path.join(BASE_DIR, "frontend.log"),
    maxBytes=5*1024*1024, backupCount=2
)
handler.setLevel(logging.INFO)
handler.setFormatter(logging.Formatter(
    "%(asctime)s %(levelname)s in %(module)s: %(message)s"
))
app.logger.addHandler(handler)
app.logger.setLevel(logging.INFO)

ALLOWED_HOSTS = {"clearancescout.com", "www.clearancescout.com"}
ENFORCE_ALLOWED_HOSTS = os.getenv("ENFORCE_ALLOWED_HOSTS", "0").lower() in ("1", "true", "yes")
_base_raw = BASE_URL.strip()
_parsed_base = urlparse(_base_raw if "://" in _base_raw else f"https://{_base_raw}") if _base_raw else None
CANONICAL_HOST = ((_parsed_base.hostname or "").lower() if _parsed_base else "")
CANONICAL_SCHEME = ((_parsed_base.scheme or "https").lower() if _parsed_base else "https")
CANONICAL_HOST_REDIRECT = os.getenv("CANONICAL_HOST_REDIRECT", "1").lower() in ("1", "true", "yes")


@app.before_request
def enforce_canonical_host():
    if not CANONICAL_HOST_REDIRECT or not CANONICAL_HOST:
        return None
    path = (request.path or "").lower().rstrip("/") or "/"
    if path in {"/.env", "/.evn"} or _request_target_is_suspicious():
        # Let the security hook handle hostile probes directly instead of
        # advertising the canonical host with an HTTP redirect.
        return None
    ip = _get_client_ip()
    if _is_ip_in_static_blocklist(ip) or _is_ip_in_db_blocklist(ip):
        return None
    if SECURITY_ENABLE_UA_GUARD and _ua_is_suspicious():
        return None
    blocked_until = _ip_temp_blocked_until.get(ip, 0.0)
    if blocked_until > time.time():
        return None
    host_header = (request.host.split(":", 1)[0] or "").lower()
    if host_header in {"127.0.0.1", "localhost"}:
        return None
    if host_header == CANONICAL_HOST:
        return None
    suffix = request.full_path if request.query_string else request.path
    if suffix.endswith("?"):
        suffix = suffix[:-1]
    target = f"{CANONICAL_SCHEME}://{CANONICAL_HOST}{suffix or '/'}"
    return redirect(target, code=308)

@app.before_request
def enforce_correct_host():
    if not ENFORCE_ALLOWED_HOSTS:
        return None
    host_header = (request.host.split(":", 1)[0] or "").lower()
    if host_header and host_header not in ALLOWED_HOSTS:
        return abort(403)
    return None

_error_timestamps = []

def log_error():
    _error_timestamps.append(time.time())

def total_requests_in_hour() -> float:
    cutoff = time.time() - 3600
    # drop old
    while _error_timestamps and _error_timestamps[0] < cutoff:
        _error_timestamps.pop(0)
    return len(_error_timestamps)

# ─── DB helpers ──────────────────────────────────────────────────────────
def get_db():
    if 'db' not in g:
        g.db = sqlite3.connect(DB_PATH, check_same_thread=False)
        g.db.row_factory = sqlite3.Row
    return g.db

@app.teardown_appcontext
def close_db(exc):
    db = g.pop('db', None)
    if db:
        db.close()

def init_db_schema():
    db = sqlite3.connect(DB_PATH, check_same_thread=False)
    cur = db.cursor()
    # Watchlist table
    cur.execute("""
    CREATE TABLE IF NOT EXISTS watchlist (
        user_id TEXT, item_id TEXT, store_id TEXT,
        brand_name TEXT, product_label TEXT, item_url TEXT,
        image_url TEXT, upc TEXT, store_zip_code TEXT,
        original_price REAL, dollar_off REAL, percentage_off REAL,
        clearance_price REAL, current_value REAL, current_clearance_value REAL,
        in_store_stock INTEGER, aisle TEXT, bay TEXT,
        location_desc TEXT, last_notified TEXT
    )""")
    watch_cols = [r[1] for r in cur.execute("PRAGMA table_info(watchlist)").fetchall()]
    if "current_value" not in watch_cols:
        cur.execute("ALTER TABLE watchlist ADD COLUMN current_value REAL")
    if "current_clearance_value" not in watch_cols:
        cur.execute("ALTER TABLE watchlist ADD COLUMN current_clearance_value REAL")
    # Backfill from legacy column if it exists.
    if "current_original_value" in watch_cols:
        cur.execute(
            """
            UPDATE watchlist
               SET current_value = COALESCE(current_value, current_original_value)
             WHERE current_original_value IS NOT NULL
            """
        )
    # Log table for quotas
    cur.execute("""
    CREATE TABLE IF NOT EXISTS iteminfo_log (
        user_id TEXT,
        lookup_type TEXT CHECK(lookup_type IN ('store','state','scanall')),
        ts DATETIME DEFAULT CURRENT_TIMESTAMP
    )""")
    cur.execute("""
CREATE TABLE IF NOT EXISTS user_tiers (
  guild_id TEXT,
  user_id  TEXT,
  tier     TEXT,
  default_state TEXT,
  PRIMARY KEY(guild_id,user_id)
)""")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS user_activity_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT DEFAULT CURRENT_TIMESTAMP,
            source TEXT NOT NULL,
            user_id TEXT,
            username TEXT,
            guild_id TEXT,
            action TEXT NOT NULL,
            details_json TEXT,
            output_link TEXT,
            ip TEXT,
            user_agent TEXT
        )
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS ix_user_activity_ts ON user_activity_log(ts DESC)")
    cur.execute("CREATE INDEX IF NOT EXISTS ix_user_activity_user ON user_activity_log(user_id, ts DESC)")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS admin_settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS ip_blocklist (
            ip_or_cidr TEXT PRIMARY KEY,
            reason TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    # ensure default_state exists on older DBs
    cols = [r[1] for r in cur.execute("PRAGMA table_info(user_tiers)").fetchall()]
    if "default_state" not in cols:
        cur.execute("ALTER TABLE user_tiers ADD COLUMN default_state TEXT")
    default_admin_settings = {
        "infinite_scans_enabled": "0",
        "scanall_enabled": "1" if SCANALL_ENABLED_DEFAULT else "0",
        "basic_iteminfo_cooldown": str(Basic_ITEMINFO_COOLDOWN),
        "basic_iteminfo_state_limit": str(Basic_ITEMINFO_STATE_DAILY_LIMIT),
        "basic_iteminfo_scanall_limit": str(Basic_ITEMINFO_SCANALL_DAILY_LIMIT),
        "state_iteminfo_cooldown": str(state_ITEMINFO_COOLDOWN),
        "state_iteminfo_state_limit": str(state_ITEMINFO_STATE_WEEKLY_LIMIT),
        "state_iteminfo_scanall_limit": str(state_ITEMINFO_SCANALL_WEEKLY_LIMIT),
        "national_iteminfo_cooldown": str(National_ITEMINFO_COOLDOWN),
        "national_iteminfo_state_limit": str(National_ITEMINFO_STATE_WEEKLY_LIMIT),
        "national_iteminfo_scanall_limit": str(National_ITEMINFO_SCANALL_WEEKLY_LIMIT),
    }
    for key, value in default_admin_settings.items():
        cur.execute("INSERT OR IGNORE INTO admin_settings(key, value) VALUES (?, ?)", (key, value))
    db.commit()
    db.close()


init_db_schema()


def _get_admin_setting(key: str, default: str = "") -> str:
    row = get_db().execute("SELECT value FROM admin_settings WHERE key=?", (key,)).fetchone()
    return str(row["value"]) if row else str(default)


def _set_admin_setting(key: str, value: str) -> None:
    db = get_db()
    db.execute(
        """
        INSERT INTO admin_settings(key, value, updated_at)
        VALUES(?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=CURRENT_TIMESTAMP
        """,
        (key, str(value)),
    )
    db.commit()


def _setting_bool(key: str, default: bool = False) -> bool:
    raw = _get_admin_setting(key, "1" if default else "0").strip().lower()
    return raw in ("1", "true", "yes", "on")


def _setting_int(key: str, default: int) -> int:
    raw = _get_admin_setting(key, str(default))
    try:
        return int(raw)
    except Exception:
        return int(default)


def runtime_limit_config() -> dict[str, int | bool]:
    return {
        "infinite_scans_enabled": _setting_bool("infinite_scans_enabled", False),
        "scanall_enabled": _setting_bool("scanall_enabled", False),
        "basic_iteminfo_cooldown": _setting_int("basic_iteminfo_cooldown", Basic_ITEMINFO_COOLDOWN),
        "basic_iteminfo_state_limit": _setting_int("basic_iteminfo_state_limit", Basic_ITEMINFO_STATE_DAILY_LIMIT),
        "basic_iteminfo_scanall_limit": _setting_int("basic_iteminfo_scanall_limit", Basic_ITEMINFO_SCANALL_DAILY_LIMIT),
        "state_iteminfo_cooldown": _setting_int("state_iteminfo_cooldown", state_ITEMINFO_COOLDOWN),
        "state_iteminfo_state_limit": _setting_int("state_iteminfo_state_limit", state_ITEMINFO_STATE_WEEKLY_LIMIT),
        "state_iteminfo_scanall_limit": _setting_int("state_iteminfo_scanall_limit", state_ITEMINFO_SCANALL_WEEKLY_LIMIT),
        "national_iteminfo_cooldown": _setting_int("national_iteminfo_cooldown", National_ITEMINFO_COOLDOWN),
        "national_iteminfo_state_limit": _setting_int("national_iteminfo_state_limit", National_ITEMINFO_STATE_WEEKLY_LIMIT),
        "national_iteminfo_scanall_limit": _setting_int("national_iteminfo_scanall_limit", National_ITEMINFO_SCANALL_WEEKLY_LIMIT),
    }


def log_user_activity(
    *,
    source: str,
    action: str,
    user_id: str | None = None,
    username: str | None = None,
    guild_id: str | None = None,
    details: dict | None = None,
    output_link: str | None = None,
    ip: str | None = None,
    user_agent: str | None = None,
) -> None:
    try:
        safe_details = json.dumps(details or {}, ensure_ascii=False)
    except Exception:
        safe_details = "{}"
    if has_request_context():
        ip = ip or _get_client_ip()
        user_agent = user_agent or (request.headers.get("User-Agent") or "")[:400]
    owns_conn = False
    db = None
    try:
        if has_app_context():
            db = get_db()
        else:
            db = sqlite3.connect(DB_PATH, check_same_thread=False)
            owns_conn = True
        db.execute(
            """
            INSERT INTO user_activity_log(
                source, user_id, username, guild_id, action, details_json, output_link, ip, user_agent
            ) VALUES(?,?,?,?,?,?,?,?,?)
            """,
            (
                source,
                str(user_id or ""),
                str(username or ""),
                str(guild_id or ""),
                str(action),
                safe_details,
                str(output_link or ""),
                str(ip or ""),
                str(user_agent or ""),
            ),
        )
        db.commit()
    except Exception:
        pass
    finally:
        if owns_conn and db is not None:
            try:
                db.close()
            except Exception:
                pass

# ─── Authentication ──────────────────────────────────────────────────────
def _get_csrf_token() -> str:
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


@app.before_request
def generate_csp_nonce():
    g.csp_nonce = secrets.token_urlsafe(16)


@app.context_processor
def inject_csrf_token():
    user = session.get("user")
    tier = user_tier() if user else "none"
    return {
        "csrf_token": _get_csrf_token,
        "csrf_token_value": _get_csrf_token(),
        "user": user,
        "tier": tier,
        "csp_nonce": getattr(g, "csp_nonce", ""),
    }


@app.route("/robots.txt")
def robots_txt():
    return send_from_directory(app.static_folder, "robots.txt")


@app.route("/favicon.ico")
def favicon_ico():
    return send_from_directory(app.static_folder, "favicon.png")


@app.route("/apple-touch-icon.png")
@app.route("/apple-touch-icon-precomposed.png")
def apple_touch_icon():
    return send_from_directory(app.static_folder, "favicon.png")


# Bait for the scanners that probe /.env on every host on the internet. Kept
# boring on purpose: this is served unauthenticated to anyone who asks, and it
# is the one string in this repo most likely to end up in someone's screenshot.
DECOY_ENV_TEXT = """
APP_ENV=production
DISCORD_BOT_TOKEN=totally-real-token-please-dont-steal
DATABASE_URL=postgres://admin:totalyreal@127.0.0.1:5432/prod
JWT_SECRET=definitely_not_the_real_secret
AWS_ACCESS_KEY_ID=AKIAI_AM_A_BOT_TRAP
AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
"""


@app.route("/.env")
@app.route("/.evn")
def decoy_env():
    return Response(DECOY_ENV_TEXT, mimetype="text/plain")


@app.before_request
def enforce_request_security():
    normalized_path = (request.path or "").lower().rstrip("/")

    # Intentionally serve a decoy env payload for scanners probing /.env.
    if normalized_path in {"/.env", "/.evn"}:
        return Response(DECOY_ENV_TEXT, mimetype="text/plain")

    # These endpoints exist specifically for load balancers and uptime probes.
    # Some probes omit User-Agent entirely, so keep them outside the generic
    # security middleware to avoid false downtime alerts.
    if normalized_path in HEALTHCHECK_PATHS:
        return None

    # The auth proxy is a separate project and should not be throttled by the
    # main app's generic request-rate limiter.
    skip_rate_limit = normalized_path == "/auth" or normalized_path.startswith("/auth/")

    if not SECURITY_ENABLE_IP_GUARD:
        return None

    ip = _get_client_ip()
    now = time.time()

    if _is_ip_in_static_blocklist(ip) or _is_ip_in_db_blocklist(ip):
        app.logger.warning("[SECURITY] Blocked request from blocked IP %s path=%s", ip, request.path)
        return jsonify(error="forbidden"), 403

    if SECURITY_ENABLE_UA_GUARD and _ua_is_suspicious():
        _security_mark_bad_event(ip, "suspicious_user_agent")
        return jsonify(error="forbidden"), 403

    with _security_lock:
        _prune_ip_security_state(now)
        if not skip_rate_limit:
            blocked_until = _ip_temp_blocked_until.get(ip, 0.0)
            if blocked_until > now:
                return jsonify(error="too_many_requests"), 429
            if blocked_until:
                _ip_temp_blocked_until.pop(ip, None)

            q10 = _ip_requests_10s[ip]
            q60 = _ip_requests_60s[ip]
            q10.append(now)
            q60.append(now)
            cut10 = now - 10.0
            cut60 = now - 60.0
            while q10 and q10[0] < cut10:
                q10.popleft()
            while q60 and q60[0] < cut60:
                q60.popleft()

            if len(q10) > SECURITY_REQ_PER_10S or len(q60) > SECURITY_REQ_PER_60S:
                _ip_temp_blocked_until[ip] = now + float(SECURITY_TEMP_BLOCK_SECS)
                app.logger.warning("[SECURITY] Rate-limit temporary block for %s (%s req/10s, %s req/60s)", ip, len(q10), len(q60))
                return jsonify(error="too_many_requests"), 429

    if _request_target_is_suspicious():
        _security_mark_bad_event(ip, "suspicious_path")
        return jsonify(error="forbidden"), 403
    return None


@app.before_request
def enforce_session_binding():
    if not SECURITY_SESSION_BINDING:
        return None
    if request.endpoint in {"login", "callback", "logout", "static", "favicon_ico", "apple_touch_icon"}:
        return None
    if request.path.startswith("/auth"):
        return None
    if request.path.startswith("/static/"):
        return None
    if not session.get("user"):
        return None

    now = time.time()
    auth_ts = float(session.get("_auth_ts") or now)
    if now - auth_ts > float(SECURITY_SESSION_MAX_AGE_SECS):
        session.clear()
        return redirect(url_for("login"))

    expected = session.get("_session_binding")
    current = _session_binding_fingerprint()
    if not expected:
        session["_session_binding"] = current
        if SECURITY_SESSION_ROLLING_REFRESH:
            session["_auth_ts"] = now
        return None
    if not hmac.compare_digest(str(expected), str(current)):
        uid = (session.get("user") or {}).get("id", "")
        app.logger.warning("[SECURITY] Session binding mismatch. user_id=%s ip=%s path=%s", uid, _get_client_ip(), request.path)
        session.clear()
        if request.path.startswith("/admin") or request.is_json:
            return jsonify(error="session_invalidated_relogin_required"), 401
        return redirect(url_for("login"))
    if SECURITY_SESSION_ROLLING_REFRESH:
        refresh_interval = max(30, SECURITY_SESSION_REFRESH_INTERVAL_SECS)
        if now - auth_ts >= float(refresh_interval):
            session["_auth_ts"] = now
    return None


_CSRF_EXEMPT_ENDPOINTS = {
    "login",
    "callback",
    "logout",
    "proxy_auth.proxy_auth",
}


@app.before_request
def enforce_csrf():
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return None
    if request.endpoint in _CSRF_EXEMPT_ENDPOINTS:
        return None
    if request.path.startswith("/auth"):
        return None
    if not session.get("user"):
        return None

    expected = session.get("_csrf_token")
    if not expected:
        expected = _get_csrf_token()
        return jsonify(error="csrf_token_missing"), 403

    supplied = (
        request.headers.get("X-CSRF-Token")
        or request.form.get("_csrf_token")
        or ((request.get_json(silent=True) or {}).get("_csrf_token"))
    )
    if not supplied or not hmac.compare_digest(str(expected), str(supplied)):
        return jsonify(error="csrf_validation_failed"), 403
    return None


@app.after_request
def add_security_headers(resp):
    try:
        if (
            has_request_context()
            and resp.status_code >= 400
            and SECURITY_ENABLE_IP_GUARD
            and not request.path.startswith("/auth")
        ):
            _security_mark_bad_event(_get_client_ip(), f"http_{resp.status_code}")
    except Exception:
        pass

    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("X-Frame-Options", "DENY")
    resp.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    resp.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
    resp.headers.setdefault("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
    if request.path.startswith("/admin"):
        resp.headers.setdefault("Cache-Control", "no-store")
        resp.headers.setdefault("Pragma", "no-cache")
        resp.headers.setdefault("X-Robots-Tag", "noindex, nofollow, noarchive, nosnippet")
    if SECURITY_CSP_ENABLED:
        nonce = getattr(g, "csp_nonce", "")
        resp.headers.setdefault(
            "Content-Security-Policy",
            f"default-src 'self'; "
            f"script-src 'self' 'nonce-{nonce}' https://cdn.jsdelivr.net https://cdnjs.cloudflare.com https://code.jquery.com; "
            f"style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://fonts.googleapis.com https://cdnjs.cloudflare.com; "
            f"font-src 'self' https://cdn.jsdelivr.net https://fonts.gstatic.com https://cdnjs.cloudflare.com data:; "
            f"img-src 'self' data: https:; "
            f"connect-src 'self' https://discord.com https://api.discord.com;",
        )
    return resp


def login_required(f):
    from functools import wraps
    @wraps(f)
    def deco(*a, **kw):
        if not session.get("user"):
            return jsonify(error="auth_required"), 401
        return f(*a, **kw)
    return deco

# ─── OAuth2 routes (login/callback/logout) ───────────────────────────────
@app.route("/login")
def login():
    oauth_state = secrets.token_urlsafe(24)
    session["oauth_state"] = oauth_state
    oauth = (
        f"{DISCORD_API_BASE}/oauth2/authorize"
        f"?client_id={DISCORD_CLIENT_ID}"
        f"&redirect_uri={quote(DISCORD_REDIRECT_URI, safe='')}"
        f"&state={quote(oauth_state, safe='')}"
        "&response_type=code&scope=identify%20guilds"
    )
    return redirect(oauth)

@app.route("/callback")
def callback():
    # handle any OAuth errors
    if err := request.args.get("error"):
        app.logger.warning("[AUTH] OAuth error: %s (%s) ip=%s",
                           err, request.args.get('error_description', ''), _get_client_ip())
        flash(f"OAuth error: {request.args.get('error_description', err)}", "danger")
        return redirect(url_for("index"))

    code = request.args.get("code")
    if not code:
        app.logger.warning("[AUTH] No OAuth code provided, ip=%s", _get_client_ip())
        flash("No code from Discord", "warning")
        return redirect(url_for("index"))

    returned_state = request.args.get("state", "")
    expected_state = session.pop("oauth_state", "")
    if not expected_state or not returned_state or not hmac.compare_digest(expected_state, returned_state):
        app.logger.warning("[AUTH] OAuth state mismatch, ip=%s", _get_client_ip())
        flash("OAuth state validation failed. Please try logging in again.", "danger")
        return redirect(url_for("index"))

    # exchange code for token
    try:
        token_res = requests.post(
            f"{DISCORD_API_BASE}/oauth2/token",
            data={
                "client_id":     DISCORD_CLIENT_ID,
                "client_secret": DISCORD_CLIENT_SECRET,
                "grant_type":    "authorization_code",
                "code":          code,
                "redirect_uri":  DISCORD_REDIRECT_URI,
                "scope":         "identify guilds"
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=10
        )
        token_res.raise_for_status()
        access_token = token_res.json()["access_token"]
    except (requests.RequestException, KeyError) as e:
        app.logger.warning("[AUTH] Token exchange failed: %s ip=%s", e, _get_client_ip())
        flash("Login failed — Discord did not return a valid token. Please try again.", "danger")
        return redirect(url_for("index"))

    # fetch user info
    try:
        user_res = requests.get(
            f"{DISCORD_API_BASE}/users/@me",
            headers={"Authorization": f"Bearer {access_token}"},
            timeout=10
        )
        user_res.raise_for_status()
        du = user_res.json()
    except requests.RequestException as e:
        app.logger.warning("[AUTH] User info fetch failed: %s ip=%s", e, _get_client_ip())
        flash("Login failed — could not fetch your Discord profile. Please try again.", "danger")
        return redirect(url_for("index"))

    # fetch all their roles in your guilds
    all_roles = set()
    guild_roles: dict[str, list[str]] = {}
    bot_headers = {"Authorization": f"Bot {TOKEN}"}
    for gid in GUILD_IDS:
        m = requests.get(
            f"{DISCORD_API_BASE}/guilds/{gid}/members/{du['id']}",
            headers=bot_headers,
            timeout=10
        )
        if m.status_code == 200:
            roles = [str(r) for r in m.json().get("roles", [])]
            all_roles.update(roles)
            guild_roles[str(gid)] = roles

    # clear any old session, then save new identity
    session.clear()
    session.permanent = True           # ← make this cookie last PERMANENT_SESSION_LIFETIME
    session["user"]  = {
        "id":       du["id"],
        "username": du["username"]
    }
    session["roles"] = list(all_roles)
    session["guild_roles"] = guild_roles
    session["_auth_ts"] = time.time()
    session["_session_binding"] = _session_binding_fingerprint()
    log_user_activity(
        source="web",
        action="login_success",
        user_id=du["id"],
        username=du["username"],
        details={"guild_count": len(guild_roles)},
    )

    return redirect(url_for("index"))

@app.route("/logout")
def logout():
    user = session.get("user") or {}
    if user:
        log_user_activity(
            source="web",
            action="logout",
            user_id=str(user.get("id", "")),
            username=str(user.get("username", "")),
        )
    session.clear()
    return redirect(url_for("index"))

# ─── Tier / Access Helpers ───────────────────────────────────────────────

def get_user_tier_from_db(guild_id: str, user_id: str) -> str:
    cur = get_db().cursor()
    cur.execute("""
      SELECT tier FROM user_tiers
       WHERE guild_id=? AND user_id=?
    """, (guild_id, user_id))
    row = cur.fetchone()
    return row["tier"] if row else "none"

def save_user_tier_to_db(guild_id: str, user_id: str, tier: str,
                         default_state: Optional[str]=None):
    db = get_db()
    db.execute("""
      INSERT INTO user_tiers (guild_id,user_id,tier,default_state)
      VALUES (?,?,?,?)
      ON CONFLICT(guild_id,user_id) DO UPDATE SET
        tier=excluded.tier, default_state=excluded.default_state
    """, (guild_id,user_id,tier,default_state))
    db.commit()

def get_env_role_for_tier(tier: str) -> Optional[str]:
    mapping = {
      "basic": BASEACCESSROLEID,
      "state": STATEACCESSROLEID,
      "national": NATIONALACCESSROLEID,
      "unlimited": None,
      "admin": None
    }
    return mapping.get(tier)

def assign_tier_role(guild_id: str, user_id: str, role_id: str, action="add") -> bool:
    method = "PUT" if action=="add" else "DELETE"
    url = f"{DISCORD_API_BASE}/guilds/{guild_id}/members/{user_id}/roles/{role_id}"
    try:
        r = requests.request(method, url, headers={"Authorization":f"Bot {TOKEN}"}, timeout=15)
        return r.ok
    except requests.RequestException:
        app.logger.exception("assign_tier_role request failed (guild=%s user=%s action=%s)", guild_id, user_id, action)
        return False


def _prune_admin_api_nonces(now: float | None = None) -> None:
    ts = now or time.time()
    stale = [nonce for nonce, row in _admin_api_nonces.items() if (not row) or row[0] <= ts]
    for nonce in stale:
        _admin_api_nonces.pop(nonce, None)


def _issue_admin_api_nonce() -> str:
    user_id = str((session.get("user") or {}).get("id") or "")
    binding = str(session.get("_session_binding") or "")
    now = time.time()
    nonce = secrets.token_urlsafe(24)
    with _admin_api_nonce_lock:
        _prune_admin_api_nonces(now)
        _admin_api_nonces[nonce] = (now + float(ADMIN_API_NONCE_TTL_SECS), user_id, binding)
    return nonce


def _consume_admin_api_nonce(nonce: str) -> bool:
    if not nonce:
        return False
    user_id = str((session.get("user") or {}).get("id") or "")
    binding = str(session.get("_session_binding") or "")
    now = time.time()
    with _admin_api_nonce_lock:
        _prune_admin_api_nonces(now)
        row = _admin_api_nonces.pop(nonce, None)
    if not row:
        return False
    expires_at, nonce_uid, nonce_binding = row
    if expires_at <= now:
        return False
    if not hmac.compare_digest(str(nonce_uid), user_id):
        return False
    if not hmac.compare_digest(str(nonce_binding), binding):
        return False
    return True

# ─── Admin Blueprint ─────────────────────────────────────────────────────
def _bot_event_loop():
    """
    The bot's running event loop, or None if it has not started yet.

    Before ``Client.run``/``start``, discord.py 2.x sets ``bot.loop`` to a
    ``_LoopSentinel`` whose ``__getattr__`` raises AttributeError. So neither
    ``bot.loop is None`` nor ``getattr(bot, "loop", None)`` tells you anything:
    the sentinel is not None, and the raise happens on the *next* attribute
    access instead. Any Flask request arriving during bot startup would take a
    500 on that.
    """
    try:
        loop = bot.loop
        if isinstance(loop, asyncio.AbstractEventLoop) and not loop.is_closed():
            return loop
    except AttributeError:
        pass
    return None


admin_bp = Blueprint(
    'admin',
    __name__,
    template_folder='templates/admin',
    url_prefix='/admin'
)

def admin_required(f):
    from functools import wraps
    @wraps(f)
    def deco(*a,**kw):
        if user_tier()!="admin":
            abort(403)
        return f(*a,**kw)
    return deco

@admin_bp.before_request
@login_required
def ensure_admin():
    if user_tier() != 'admin':
        abort(403)
    # Only allow direct browser navigation to the admin shell itself.
    # All other admin routes are API endpoints and must be requested via
    # same-origin XHR/fetch with an explicit CSRF header.
    if request.endpoint == "admin.index":
        return None

    if request.headers.get("X-Requested-With", "") != "XMLHttpRequest":
        abort(404)

    expected = session.get("_csrf_token") or _get_csrf_token()
    supplied = request.headers.get("X-CSRF-Token", "")
    if not supplied or not hmac.compare_digest(str(expected), str(supplied)):
        abort(403)
    if request.endpoint != "admin.admin_issue_nonce":
        nonce = request.headers.get("X-Admin-Nonce", "")
        if not _consume_admin_api_nonce(nonce):
            return jsonify(error="Invalid Auth"), 403

# endpoint is pinned so this stays "admin.index" for templates/base.html, which
# calls url_for('admin.index'). The function is named distinctly because the
# frontend route below also defined a module-level `index`, shadowing this one.
@admin_bp.route("/", endpoint="index")
def admin_index():
    return render_template("admin/index.html", settings=runtime_limit_config())


@admin_bp.route("/nonce", methods=["POST"])
def admin_issue_nonce():
    nonce = _issue_admin_api_nonce()
    return jsonify({"nonce": nonce, "ttl_secs": int(ADMIN_API_NONCE_TTL_SECS)})


@admin_bp.route("/summary")
def admin_summary():
    db = get_db()
    total_watch = db.execute("SELECT COUNT(*) AS n FROM watchlist").fetchone()["n"]
    total_users = db.execute("SELECT COUNT(DISTINCT user_id) AS n FROM watchlist").fetchone()["n"]
    recent_actions = db.execute(
        """
        SELECT COUNT(*) AS n
          FROM user_activity_log
         WHERE ts >= datetime('now', '-24 hours')
        """
    ).fetchone()["n"]
    with _scan_results_lock:
        inflight = int(sum(1 for v in _scan_results.values() if v.get("status") in ("queued", "running")))
    return jsonify(
        {
            "total_watch_entries": int(total_watch or 0),
            "active_watch_users": int(total_users or 0),
            "activity_24h": int(recent_actions or 0),
            "scan_jobs_inflight": inflight,
            "settings": runtime_limit_config(),
        }
    )


@admin_bp.route("/activity")
def admin_activity():
    limit_raw = request.args.get("limit", "200")
    user_filter = (request.args.get("user_id") or "").strip()
    action_filter = (request.args.get("action") or "").strip()
    source_filter = (request.args.get("source") or "").strip()
    try:
        limit = max(1, min(1000, int(limit_raw)))
    except Exception:
        limit = 200

    sql = """
        SELECT id, ts, source, user_id, username, guild_id, action, details_json, output_link, ip
          FROM user_activity_log
    """
    where = []
    params: list[str | int] = []
    if user_filter:
        where.append("user_id = ?")
        params.append(user_filter)
    if action_filter:
        where.append("action = ?")
        params.append(action_filter)
    if source_filter:
        where.append("source = ?")
        params.append(source_filter)
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(limit)
    rows = get_db().execute(sql, params).fetchall()
    out = []
    for row in rows:
        try:
            details = json.loads(row["details_json"] or "{}")
        except Exception:
            details = {}
        out.append(
            {
                "id": row["id"],
                "ts": row["ts"],
                "source": row["source"],
                "user_id": row["user_id"],
                "username": row["username"],
                "guild_id": row["guild_id"],
                "action": row["action"],
                "details": details,
                "output_link": row["output_link"],
                "ip": row["ip"],
            }
        )
    return jsonify(out)

# 1) Servers & perms
@admin_bp.route("/servers")
def list_servers():
    try:
        resp = requests.get(
            f"{DISCORD_API_BASE}/users/@me/guilds",
            headers={"Authorization": f"Bot {TOKEN}"},
            timeout=10
        )
        resp.raise_for_status()
        guilds = resp.json()
    except requests.RequestException as exc:
        app.logger.warning("Discord API guild list request failed: %s", exc)
        return jsonify(error="discord_api_unavailable"), 502
    except ValueError as exc:
        app.logger.warning("Discord API guild list returned invalid JSON: %s", exc)
        return jsonify(error="discord_api_invalid_response"), 502
    out=[]
    for guild in guilds:
        bitfield=int(guild.get("permissions",0))
        perms=Permissions(bitfield)
        allowed=[f for f in Permissions.VALID_FLAGS if getattr(perms,f)]
        out.append({"id":guild["id"],"name":guild["name"],"perms":allowed})
    return jsonify(out)

# 1b) Roles
@admin_bp.route("/roles/<guild_id>")
def list_roles(guild_id):
    if bot is None:
        abort(503, description="Discord bot is not available on this server.")
    guild=bot.get_guild(int(guild_id))
    if not guild: abort(404)
    bot_pos=max(r.position for r in guild.me.roles)
    out=[{"id":str(r.id),"name":r.name,"manageable":r.position<bot_pos}
         for r in guild.roles]
    return jsonify(out)

# 1c) Users
@admin_bp.route("/users/<guild_id>")
def list_users(guild_id):
    if bot is None:
        abort(503, description="Discord bot is not available on this server.")
    try:
        resp = requests.get(
            f"{DISCORD_API_BASE}/guilds/{guild_id}/members?limit=1000",
            headers={"Authorization": f"Bot {TOKEN}"},
            timeout=10
        )
        resp.raise_for_status()
        members = resp.json()
    except requests.RequestException as exc:
        app.logger.warning("Discord API member list request failed for guild=%s: %s", guild_id, exc)
        return jsonify(error="discord_api_unavailable"), 502
    except ValueError as exc:
        app.logger.warning("Discord API member list returned invalid JSON for guild=%s: %s", guild_id, exc)
        return jsonify(error="discord_api_invalid_response"), 502
    out=[]
    for m in members:
      out.append({
        "id":m["user"]["id"],
        "username":m["user"]["username"],
        "roles":m.get("roles",[])
      })
    return jsonify(out)

# 1d) Modify one user-role
@admin_bp.route("/role", methods=["POST"])
def modify_role():
    d = request.get_json(silent=True) or {}
    guild_id = str(d.get("guild") or "").strip()
    user_id = str(d.get("user") or "").strip()
    role_id = str(d.get("role") or "").strip()
    action = str(d.get("action") or "").strip().lower()
    if action not in {"add", "remove"} or not (guild_id and user_id and role_id):
        return jsonify(success=False, error="Invalid payload"), 400
    ok = assign_tier_role(guild_id, user_id, role_id, action)
    log_user_activity(
        source="web",
        action="admin_modify_role",
        user_id=(session.get("user") or {}).get("id"),
        username=(session.get("user") or {}).get("username"),
        guild_id=guild_id,
        details={"target_user_id": user_id, "role_id": role_id, "role_action": action, "success": bool(ok)},
    )
    return jsonify(success=ok), (200 if ok else 400)

# 1e) Fetch for modal
@admin_bp.route("/userroles/<guild_id>/<user_id>")
def get_user_roles(guild_id,user_id):
    if bot is None:
        abort(503, description="Discord bot is not available on this server.")
    guild = bot.get_guild(int(guild_id))
    if not guild:
        abort(404)
    member = guild.get_member(int(user_id))
    if member is None:
        loop = _bot_event_loop()
        if loop is None:
            abort(503, description="Discord bot is not running.")
        fut = run_coroutine_threadsafe(guild.fetch_member(int(user_id)), loop)
        member = fut.result(timeout=15)
    bot_top = max(r.position for r in guild.me.roles)
    all_roles = [{"id": str(r.id), "name": r.name, "manageable": r.position < bot_top} for r in guild.roles]
    current = [str(r.id) for r in member.roles]
    return jsonify(all=all_roles, current=current)
# ─── Cached store→city map ───────────────────────────────────────────────
_STORE_CITY_MAP = None

def get_store_city_map() -> dict:
    global _STORE_CITY_MAP
    if _STORE_CITY_MAP is not None:
        return _STORE_CITY_MAP
    stores_json_path = os.path.join(BASE_DIR, "stores_by_state.json")
    try:
        with open(stores_json_path, "r") as f:
            stores_by_state = json.load(f)
    except FileNotFoundError:
        _STORE_CITY_MAP = {}
        return _STORE_CITY_MAP
    m = {}
    for state_list in stores_by_state.values():
        for st in state_list:
            sid = str(st.get("storeId", ""))
            if sid:
                m[sid] = st.get("Name", "")
    _STORE_CITY_MAP = m
    return _STORE_CITY_MAP

# 2) User-Tier Management
@admin_bp.route("/tiers/<guild_id>")
@login_required
@admin_required
def get_tiers(guild_id):
    """
    List every member of the guild along with their stored tier.
    """
    guild = bot.get_guild(int(guild_id))
    if not guild:
        abort(404, "Guild not found")
    rows = []
    for m in guild.members:
        tier = get_user_tier_from_db(guild_id, str(m.id))
        rows.append({
            "id":       str(m.id),
            "username": m.name,
            "tier":     tier
        })
    return jsonify(rows)

@admin_bp.route("/tiers", methods=["POST"])
@login_required
@admin_required
def update_tier():
    """
    Promote/demote a user’s tier by assigning the corresponding role
    (as configured in your .env) and persisting it.
    """
    data = request.get_json() or {}
    gid, uid, new_tier = data.get("guild"), data.get("user"), data.get("tier")
    if not (gid and uid and new_tier):
        return jsonify(success=False, error="Missing parameters"), 400
    gid = str(gid).strip()
    uid = str(uid).strip()
    new_tier = str(new_tier).strip().lower()
    if new_tier not in {"none", "basic", "state", "national", "unlimited"}:
        return jsonify(success=False, error="Invalid tier"), 400

    managed_roles = {
        str(r).strip()
        for r in [BASEACCESSROLEID, STATEACCESSROLEID, NATIONALACCESSROLEID]
        if str(r).strip() and str(r).strip() != "0"
    }
    for role_id in managed_roles:
        assign_tier_role(gid, uid, role_id, action="remove")

    role_id = get_env_role_for_tier(new_tier)
    if role_id and role_id != "0":
        if not assign_tier_role(gid, uid, role_id, action="add"):
            return jsonify(success=False, error="Discord API error while assigning tier role"), 500

    save_user_tier_to_db(gid, uid, new_tier)
    log_user_activity(
        source="web",
        action="admin_update_tier",
        user_id=(session.get("user") or {}).get("id"),
        username=(session.get("user") or {}).get("username"),
        guild_id=gid,
        details={"target_user_id": uid, "new_tier": new_tier},
    )
    return jsonify(success=True)


@admin_bp.route("/access/<guild_id>")
@login_required
@admin_required
def list_access(guild_id):
    try:
        members = requests.get(
            f"{DISCORD_API_BASE}/guilds/{guild_id}/members?limit=1000",
            headers={"Authorization": f"Bot {TOKEN}"},
            timeout=15,
        )
    except requests.RequestException as exc:
        app.logger.warning("Discord API access member request failed for guild=%s: %s", guild_id, exc)
        return jsonify(error="discord_api_unavailable"), 502
    if not members.ok:
        abort(404, "Guild not found or bot cannot fetch guild members")
    try:
        member_rows = members.json()
    except ValueError as exc:
        app.logger.warning("Discord API access member request returned invalid JSON for guild=%s: %s", guild_id, exc)
        return jsonify(error="discord_api_invalid_response"), 502

    rows = []
    for m in member_rows:
        uid = str((m.get("user") or {}).get("id") or "")
        username = str((m.get("user") or {}).get("username") or uid)
        role_tier = _tier_from_roles({str(rid) for rid in (m.get("roles") or [])})
        stored_tier = get_user_tier_from_db(guild_id, uid)
        if stored_tier == "admin":
            stored_tier = "none"
        effective_tier = role_tier if _tier_rank(role_tier) >= _tier_rank(stored_tier) else stored_tier
        rows.append(
            {
                "id": uid,
                "username": username,
                "role_tier": role_tier,
                "stored_tier": stored_tier,
                "effective_tier": effective_tier,
            }
        )
    return jsonify(rows)


@admin_bp.route("/settings", methods=["GET", "POST"])
@login_required
@admin_required
def admin_settings_api():
    if request.method == "GET":
        return jsonify(runtime_limit_config())

    data = request.get_json(silent=True) or {}
    allowed_keys = {
        "infinite_scans_enabled",
        "scanall_enabled",
        "basic_iteminfo_cooldown",
        "basic_iteminfo_state_limit",
        "basic_iteminfo_scanall_limit",
        "state_iteminfo_cooldown",
        "state_iteminfo_state_limit",
        "state_iteminfo_scanall_limit",
        "national_iteminfo_cooldown",
        "national_iteminfo_state_limit",
        "national_iteminfo_scanall_limit",
    }
    updated = {}
    for key, value in data.items():
        if key not in allowed_keys:
            continue
        if key.endswith("_enabled"):
            val = "1" if str(value).lower() in ("1", "true", "yes", "on") else "0"
        else:
            try:
                val = str(int(value))
            except Exception:
                continue
        _set_admin_setting(key, val)
        updated[key] = val

    log_user_activity(
        source="web",
        action="admin_update_settings",
        user_id=(session.get("user") or {}).get("id"),
        username=(session.get("user") or {}).get("username"),
        details={"updated": updated},
    )
    return jsonify(success=True, updated=updated, settings=runtime_limit_config())


@admin_bp.route("/ip-blocklist", methods=["GET", "POST", "DELETE"])
@login_required
@admin_required
def admin_ip_blocklist():
    db = get_db()
    if request.method == "GET":
        rows = db.execute(
            "SELECT ip_or_cidr, reason, created_at FROM ip_blocklist ORDER BY created_at DESC"
        ).fetchall()
        with _security_lock:
            now = time.time()
            temp = [
                {"ip": ip, "blocked_until": ts}
                for ip, ts in _ip_temp_blocked_until.items()
                if ts > now
            ]
        return jsonify(
            {
                "manual": [dict(r) for r in rows],
                "temporary": temp,
            }
        )

    data = request.get_json(silent=True) or {}
    entry = str(data.get("ip_or_cidr") or "").strip()
    reason = str(data.get("reason") or "").strip()[:300]
    parsed = _parse_ip_entry(entry)
    if request.method == "POST":
        if not parsed:
            return jsonify(success=False, error="Invalid IP/CIDR"), 400
        db.execute(
            "INSERT OR REPLACE INTO ip_blocklist(ip_or_cidr, reason, created_at) VALUES(?,?,CURRENT_TIMESTAMP)",
            (entry, reason),
        )
        db.commit()
        _refresh_static_ip_blocks(force=True)
        log_user_activity(
            source="web",
            action="admin_block_ip",
            user_id=(session.get("user") or {}).get("id"),
            username=(session.get("user") or {}).get("username"),
            details={"ip_or_cidr": entry, "reason": reason},
        )
        return jsonify(success=True)

    # DELETE
    if not entry:
        return jsonify(success=False, error="ip_or_cidr is required"), 400
    db.execute("DELETE FROM ip_blocklist WHERE ip_or_cidr=?", (entry,))
    db.commit()
    log_user_activity(
        source="web",
        action="admin_unblock_ip",
        user_id=(session.get("user") or {}).get("id"),
        username=(session.get("user") or {}).get("username"),
        details={"ip_or_cidr": entry},
    )
    return jsonify(success=True)

# 3) Scheduled Jobs Control
# @admin_bp.route("/jobs")
# @login_required
# @admin_required
# def jobs_status():
#     """
#     Returns the health of your background loops and queue.
#     """
#     return jsonify({
#         "queue_length": pending_requests.qsize(),
#         "workers":      len(active_getdeals),
#         "autodeals_running": bool(auto_deals_task and not auto_deals_task.done())
#     })



# @admin_bp.route("/jobs/trigger_scan", methods=["POST"])
# @login_required
# @admin_required
# def jobs_trigger_scan():
#     """
#     Manually kick off a price‐drop scan.
#     """
#     # fire-and-forget on the bot’s loop
#     bot.loop.create_task(run_price_drop_scan())
#     return jsonify(success=True)

# @admin_bp.route("/jobs/toggle_autodeals", methods=["POST"])
# @login_required
# @admin_required
# def jobs_toggle_autodeals():
#     """
#     Pause or resume your auto‐deals loop.
#     """
#     global auto_deals_task
#     if auto_deals_task and not auto_deals_task.done():
#         auto_deals_task.cancel()
#     else:
#         auto_deals_task = bot.loop.create_task(auto_deals_loop())
#     return jsonify(success=True)

# 4) Watchlist Inspector
@admin_bp.route("/watchlist")
def watchlist_inspector():
    q=request.args.get("q","").lower()
    db=get_db(); cur=db.cursor()
    sql="SELECT rowid AS id, user_id, item_id, store_id, last_notified FROM watchlist"
    params=[]
    if q:
        sql+=" WHERE user_id LIKE ? OR item_id LIKE ? OR store_id LIKE ?"
        params=[f"%{q}%"]*3
    rows=cur.execute(sql,params).fetchall()
    return jsonify([dict(r) for r in rows])

@admin_bp.route("/watchlist/<int:rowid>", methods=["DELETE"])
def watch_delete(rowid):
    db=get_db(); db.execute("DELETE FROM watchlist WHERE rowid=?", (rowid,)); db.commit()
    return jsonify(success=True)

# 7) Broadcast / DM
BROADCAST_MAX_MESSAGE_CHARS = 2000  # Discord's own limit for a message body


@admin_bp.route("/broadcast", methods=["POST"])
def broadcast():
    """
    DM every targeted user.

    Previously this indexed request.json directly (`d["scope"]`), so any
    malformed body was a 500 rather than a 400, and `bot.get_guild(...).members`
    raised AttributeError whenever the guild id was simply unknown to the bot.

    The more serious defect was scheduling the sends with
    ``bot.loop.create_task``. Flask runs in a daemon thread while the bot owns
    the event loop in the main thread, and create_task is not thread-safe: from
    the wrong thread it mutates loop state without waking the loop, so the DMs
    may never be delivered and the loop's internals can be corrupted.
    ``run_coroutine_threadsafe`` is the supported cross-thread call, and it is
    what the rest of this module already uses.
    """
    if bot is None:
        return jsonify(error="Discord bot is not available on this server."), 503

    payload = request.get_json(silent=True) or {}
    scope = str(payload.get("scope") or "").strip()
    msg = str(payload.get("message") or "").strip()

    if scope not in ("all", "guild"):
        return jsonify(error="scope must be 'all' or 'guild'"), 400
    if not msg:
        return jsonify(error="message must not be empty"), 400
    if len(msg) > BROADCAST_MAX_MESSAGE_CHARS:
        return jsonify(
            error=f"message exceeds Discord's {BROADCAST_MAX_MESSAGE_CHARS}-character limit"
        ), 400

    if scope == "all":
        targets = list(bot.users)
    else:
        raw_guild = str(payload.get("guild") or "").strip()
        if not raw_guild.isdigit():
            return jsonify(error="guild must be a numeric guild id"), 400
        guild = bot.get_guild(int(raw_guild))
        if guild is None:
            return jsonify(error="unknown guild"), 404
        targets = list(guild.members)

    loop = _bot_event_loop()
    if loop is None:
        return jsonify(error="Discord bot is not running."), 503

    queued = 0
    for user in targets:
        if getattr(user, "bot", False):
            continue
        try:
            run_coroutine_threadsafe(user.send(msg), loop)
            queued += 1
        except Exception:
            # A closed DM channel or a blocked bot is an expected per-user
            # outcome, not a reason to abandon the rest of the broadcast.
            app.logger.debug("broadcast: could not queue DM for %s", getattr(user, "id", "?"))

    app.logger.info("[ADMIN] broadcast scope=%s queued=%d/%d", scope, queued, len(targets))
    return jsonify(success=True, queued=queued, targets=len(targets))

# 8) Health & Usage Alerts
@admin_bp.route("/alerts")
def alerts_status():
    err_last=[t for t in _error_timestamps if t>time.time()-3600]
    rate=len(err_last)/max(1,total_requests_in_hour())
    return jsonify(error_rate=rate)

@admin_bp.route("/alerts/test", methods=["POST"])
def alerts_test():
    log_error()
    return jsonify(success=True)

# Environment & logs
# @admin_bp.route("/env", methods=["POST"])
# def save_env():
#     with open(os.path.join(BASE_DIR,".env"),"w") as f:
#         f.write(request.json.get("env",""))
#     return jsonify(status="ok")

@admin_bp.route("/logs")
def view_logs():
    log_path = os.path.join(BASE_DIR, "frontend.log")
    try:
        lines = open(log_path, "r", encoding="utf-8", errors="ignore").read().splitlines()[-200:]
    except FileNotFoundError:
        lines = []
    return jsonify(lines)

app.register_blueprint(admin_bp)
# ─── Session‐based Tier Logic ────────────────────────────────────────────
def _tier_rank(tier_name: str) -> int:
    ranks = {
        "none": 0,
        "basic": 1,
        "state": 2,
        "national": 3,
        "unlimited": 4,
        "admin": 5,
    }
    return ranks.get(str(tier_name or "none").lower(), 0)


def _tier_from_roles(role_ids: set[str]) -> str:
    national = {x.strip() for x in NATIONALACCESSROLEID.split(",") if x.strip() and x.strip() != "0"}
    state = {x.strip() for x in STATEACCESSROLEID.split(",") if x.strip() and x.strip() != "0"}
    basic = {x.strip() for x in BASEACCESSROLEID.split(",") if x.strip() and x.strip() != "0"}
    if role_ids & national:
        return "national"
    if role_ids & state:
        return "state"
    if role_ids & basic:
        return "basic"
    return "none"


def user_tier(guild_id: str | None = None):
    """
    Returns one of "none","basic","state","national","unlimited","admin".
    For multi-guild users, this resolves the highest tier among the configured guilds.
    """
    uid = (session.get("user") or {}).get("id")
    if not uid:
        return "none"

    admin_override_ids = {x.strip() for x in ADMIN.split(",") if x.strip()}
    if uid in admin_override_ids:
        return "admin"

    # If all role gates are disabled globally, treat as unlimited.
    if (BASEACCESSROLEID == "0" and STATEACCESSROLEID == "0" and NATIONALACCESSROLEID == "0"):
        return "unlimited"

    guild_roles = session.get("guild_roles") or {}
    if not isinstance(guild_roles, dict):
        guild_roles = {}

    def _effective_for_guild(gid: str) -> str:
        role_tier = _tier_from_roles(set(str(r) for r in guild_roles.get(gid, [])))
        stored_tier = get_user_tier_from_db(gid, uid)
        if stored_tier == "admin":
            stored_tier = "none"
        return role_tier if _tier_rank(role_tier) >= _tier_rank(stored_tier) else stored_tier

    if guild_id:
        return _effective_for_guild(str(guild_id))

    tiers = []
    for gid in GUILD_IDS:
        tiers.append(_effective_for_guild(str(gid)))
    if not tiers:
        # Legacy fallback
        tiers.append(_tier_from_roles(set(str(r) for r in session.get("roles", []))))
    return max(tiers, key=_tier_rank) if tiers else "none"

def has_access(env_var_name):
    """
    Returns True if the current user may use whatever that env var gates.
    1) Admins always get True
    2) env_var=="0" → open to everyone
    3) Otherwise user must have that role in session["roles"].
    """
    # Admin override
    admin_ids = {x.strip() for x in ADMIN.split(",") if x.strip()}
    uid = session.get("user", {}).get("id")
    if uid and uid in admin_ids:
        return True

    required = os.getenv(env_var_name, "0")
    if required == "0":
        return True

    role_union = set(str(r) for r in session.get("roles", ()))
    guild_roles = session.get("guild_roles") or {}
    if isinstance(guild_roles, dict):
        for values in guild_roles.values():
            role_union.update(str(v) for v in (values or []))
    return required in role_union

def get_usage_counts(user_id: str, period:str="daily"):
    """
    Count state/scanall in last 1 day or 7 days.
    """
    now = datetime.utcnow()
    since = now - timedelta(days=7 if period=="weekly" else 1)
    cur = get_db().cursor()
    cur.execute(
        "SELECT COUNT(*) FROM iteminfo_log WHERE user_id=? AND lookup_type='state' AND ts>=?",
        (user_id, since.isoformat())
    )
    used_state   = cur.fetchone()[0] or 0
    cur.execute(
        "SELECT COUNT(*) FROM iteminfo_log WHERE user_id=? AND lookup_type='scanall' AND ts>=?",
        (user_id, since.isoformat())
    )
    used_scanall = cur.fetchone()[0] or 0
    return {"state":used_state,"scanall":used_scanall}

# ─── Frontend Routes ─────────────────────────────────────────────────────
@app.route("/", endpoint="index")
def index():
    user = session.get("user")
    if not user:
        return render_template("landing.html")
    count = get_db().execute(
        "SELECT COUNT(*) FROM watchlist WHERE user_id=?",
        (user["id"],)
    ).fetchone()[0]
    return render_template(
        "home.html",
        user=user,
        monitored_count=count,
        used_state=0, limit_state=float("inf"),
        used_scanall=0, limit_scanall=float("inf"),
        tier=user_tier()
    )

@app.route("/monitor")
def monitor():
    user = session.get("user")
    if not user:
        # show the member-only page if not logged in
        return render_template("member_only.html"), 403
    rows = get_db().execute(
        "SELECT * FROM watchlist WHERE user_id=?",
        (user["id"],)
    ).fetchall()
    return render_template("monitor.html", watchlist=rows, user=user)

@app.route("/search")
def products():
    user = session.get("user")
    if not user:
        # show the member-only page if not logged in
        return render_template("member_only.html"), 403
    uid     = user["id"]
    usage   = get_usage_counts(uid, period="daily")
    tier    = user_tier()
    settings = runtime_limit_config()
    infinite_scans_enabled = bool(settings.get("infinite_scans_enabled"))

    if infinite_scans_enabled:
        raw_state, raw_scanall = -1, -1
    elif tier in ("national","unlimited"):
        raw_state, raw_scanall = (
            int(settings["national_iteminfo_state_limit"]),
            int(settings["national_iteminfo_scanall_limit"]),
        )
    elif tier=="state":
        raw_state, raw_scanall = (
            int(settings["state_iteminfo_state_limit"]),
            int(settings["state_iteminfo_scanall_limit"]),
        )
    elif tier=="basic":
        raw_state, raw_scanall = (
            int(settings["basic_iteminfo_state_limit"]),
            int(settings["basic_iteminfo_scanall_limit"]),
        )
    else:
        raw_state, raw_scanall = 0, 0

    def inf(x): return float("inf") if x<0 else x

    # ─── Accept redirect params to auto-start a scan ────────────────
    auto = request.args.get("auto") == "1"
    auto_itemid = request.args.get("itemid", "").strip()
    auto_state = (request.args.get("state", "").strip() or "").upper()
    auto_storeid = request.args.get("storeid", "").strip()

    # Basic validation / sanitization
    if auto_itemid and not auto_itemid.isdigit():
        auto_itemid = ""
    if auto_storeid and not auto_storeid.isdigit():
        auto_storeid = ""
    if auto_state and not re.fullmatch(r"[A-Z]{2}", auto_state):
        auto_state = ""

    return render_template(
        "search.html",
        user=user,
        used_state=usage["state"],
        limit_state=inf(raw_state),
        used_scanall=usage["scanall"],
        limit_scanall=inf(raw_scanall),
        tier=tier,
        scanall_enabled=bool(settings.get("scanall_enabled")),
        infinite_scans_enabled=infinite_scans_enabled,
        # Auto-run context for redirects
        autorun=(auto and bool(auto_itemid) and (bool(auto_state) or bool(auto_storeid))),
        auto_itemid=auto_itemid,
        auto_state=auto_state,
        auto_storeid=auto_storeid,
    )

def _apply_iteminfo_filters(items: list[dict], *, clearance_only: bool, sort_stock: bool, sort_price: bool) -> list[dict]:
    out = list(items)
    if clearance_only:
        def _is_clearance(v):
            if isinstance(v, (int, float)):
                return True
            if isinstance(v, str):
                t = v.strip().lower()
                return t.startswith("potential") or t.replace("$", "").replace(",", "").replace(".", "", 1).isdigit()
            return False
        out = [i for i in out if _is_clearance(i.get("clearanceValue"))]

    if sort_stock:
        def _stock_num(i):
            try:
                return float(i.get("inStoreStock") or 0)
            except Exception:
                return 0.0
        out.sort(key=lambda i: -_stock_num(i))
    if sort_price:
        def _clr_price(i):
            v = i.get("clearanceValue")
            try:
                return float(v)
            except (TypeError, ValueError):
                return 0.01 if isinstance(v, str) and "penny" in v.lower() else float("inf")
        out.sort(key=_clr_price)
    return out


def _annotate_watched(items: list[dict], uid: str) -> None:
    con = None
    try:
        con = sqlite3.connect(DB_PATH, check_same_thread=False)
        cur = con.cursor()
        item_ids = {str(i.get("itemId", "")) for i in items}
        if len(item_ids) == 1:
            (iid,) = tuple(item_ids)
            cur.execute("SELECT store_id FROM watchlist WHERE user_id=? AND item_id=?", (uid, iid))
            watched_stores = {str(r[0]) for r in cur.fetchall()}
            for it in items:
                it["watched"] = str(it.get("storeId", "")) in watched_stores
        else:
            cur.execute("SELECT item_id, store_id FROM watchlist WHERE user_id=?", (uid,))
            watched_pairs = {(str(r[0]), str(r[1])) for r in cur.fetchall()}
            for it in items:
                it["watched"] = (str(it.get("itemId", "")), str(it.get("storeId", ""))) in watched_pairs
    except Exception as e:
        app.logger.warning(f"Could not annotate watched status: {e}")
    finally:
        if con:
            con.close()


def _read_json_file(path: str) -> dict:
    try:
        if not path or not os.path.exists(path):
            return {}
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _scanner_failed_pair_count(path: str) -> int:
    data = _read_json_file(path)
    if "failedPairs" in data:
        try:
            return max(0, int(data.get("failedPairs") or 0))
        except Exception:
            return 0
    failed_pairs = data.get("failed_pairs")
    return len(failed_pairs) if isinstance(failed_pairs, list) else 0


def _append_jsonl_unique(primary_path: str, extra_path: str) -> int:
    if not primary_path or not extra_path or not os.path.exists(extra_path):
        return 0
    seen: set[tuple[str, str]] = set()
    if os.path.exists(primary_path):
        try:
            with open(primary_path, "r", encoding="utf-8") as f:
                for line in f:
                    try:
                        obj = json.loads(line)
                    except Exception:
                        continue
                    seen.add((str(obj.get("itemId") or ""), str(obj.get("storeId") or "")))
        except Exception:
            pass

    appended = 0
    with open(extra_path, "r", encoding="utf-8") as src, open(primary_path, "a", encoding="utf-8") as dst:
        for line in src:
            try:
                obj = json.loads(line)
            except Exception:
                continue
            key = (str(obj.get("itemId") or ""), str(obj.get("storeId") or ""))
            if key in seen:
                continue
            dst.write(json.dumps(obj, ensure_ascii=False) + "\n")
            seen.add(key)
            appended += 1
    return appended


_itemscan_cache = itemscan_cache.ItemScanCache(
    os.path.join(BASE_DIR or os.path.dirname(os.path.abspath(__file__)), ".itemscan_cache")
)


def _iteminfo_stores_by_state() -> dict:
    """The same store file the scanners read, so scopes agree on what exists."""
    try:
        with open(os.path.join(BASE_DIR, "stores_by_state.json")) as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _iteminfo_read_rows(path: str) -> list:
    rows = []
    try:
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except ValueError:
                    continue
    except OSError:
        pass
    return rows


def _iteminfo_write_rows(path: str, rows: list) -> None:
    try:
        with open(path, "w") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    except OSError:
        app.logger.warning("[ITEMINFO_WEB] could not merge cached rows into %s", path)


def _run_iteminfo_job(job_id: str, job: dict) -> None:
    uid = job["uid"]
    output_file = job["output_file"]
    summary_file = job.get("summary_file")
    failed_pairs_file = job.get("failed_pairs_file")
    cmd = list(job["cmd"])
    timeout = int(job["timeout"])
    lease = None
    result = None
    try:
        _set_scan_job(job_id, status="running", started_at=time.time())

        # Answer from cache where we can, and where we cannot, scan only the
        # part nobody has answered yet. A single-store lookup is skipped on
        # purpose: it is the cheapest scan and the one people run wanting the
        # number as it is right now.
        cached_rows: list = []
        covered_states: list = []
        reused_states: set = set()
        # The job calls it "searchterm"; reading "item_id" here would have left
        # the cache permanently empty without anything failing.
        item_for_cache = str(job.get("searchterm") or "")
        scope_state = str(job.get("state") or "").upper()
        scope_all = bool(job.get("scan_all"))
        if item_for_cache and (scope_state or scope_all):
            stores_by_state = _iteminfo_stores_by_state()
            if scope_state:
                hit = _itemscan_cache.get_state(item_for_cache, scope_state)
                if hit is not None:
                    _iteminfo_write_rows(output_file, hit)
                    _set_scan_job(job_id, status="completed", completed_at=time.time(),
                                  telemetry={"cache": "state-hit", "rows": len(hit)})
                    app.logger.info("[ITEMINFO_WEB] served %s/%s from cache (%d rows)",
                                    item_for_cache, scope_state, len(hit))
                    return
                covered_states = [scope_state]
            else:
                every = itemscan_cache.all_states(stores_by_state)
                have = _itemscan_cache.cached_states(item_for_cache, every)
                covered_states = every
                if have:
                    reused_states = set(have)
                    cached_rows = [r for rows in have.values() for r in rows]
                    missing = [s for s in every if s not in have]
                    if not missing:
                        _iteminfo_write_rows(output_file, cached_rows)
                        _set_scan_job(job_id, status="completed", completed_at=time.time(),
                                      telemetry={"cache": "scanall-hit", "rows": len(cached_rows)})
                        app.logger.info("[ITEMINFO_WEB] served %s scan-all entirely from cache "
                                        "(%d rows)", item_for_cache, len(cached_rows))
                        return
                    # Hand the scanner an explicit pair list so the states we
                    # already know are work not done, rather than work repeated.
                    pairs = itemscan_cache.pairs_excluding(stores_by_state, have.keys())
                    pairs_path = make_runtime_file_path(
                        prefix=f"iteminfo_pairs_{job_id}", suffix=".json", namespace="web_iteminfo")
                    try:
                        with open(pairs_path, "w") as fh:
                            json.dump(pairs, fh)
                        cmd = [c for c in cmd if c != "--scan-all"] + ["--pairs-file", pairs_path]
                        app.logger.info(
                            "[ITEMINFO_WEB] %s scan-all reusing %d cached state(s); "
                            "scanning %d of %d stores",
                            item_for_cache, len(have), len(pairs),
                            sum(len(v) for v in stores_by_state.values()),
                        )
                    except OSError:
                        cached_rows = []
                        reused_states = set()

        if "--browser" in cmd:
            strict_scan_all = "--scan-all" in cmd
            requested_browsers = max(1, command_requested_browsers(cmd))
            if strict_scan_all:
                requested_browsers = max(2, requested_browsers)
            try:
                lease = _web_capacity_manager.acquire_blocking(
                    user_id=uid,
                    requested_slots=requested_browsers,
                    timeout_secs=min(float(timeout), 240.0),
                    allow_partial=not strict_scan_all,
                )
                cmd = with_multi_browser(cmd, lease.slots)
            except TimeoutError:
                _set_scan_job(
                    job_id,
                    status="failed",
                    error="Timed out waiting for browser capacity",
                    completed_at=time.time(),
                )
                return

        result = run_managed_subprocess(cmd=cmd, timeout=timeout, cwd=BASE_DIR)
        if result.get("timed_out"):
            _set_scan_job(
                job_id,
                status="timed_out",
                error="Lookup timed out",
                completed_at=time.time(),
                telemetry=result,
            )
            log_user_activity(
                source="web",
                action="iteminfo_job_timed_out",
                user_id=uid,
                username=job.get("username", ""),
                details={"job_id": job_id, **(job.get("action_details") or {})},
            )
            return
        result_rc_raw = result.get("returncode", -1)
        result_rc = int(result_rc_raw) if result_rc_raw is not None else -1

        # A scan that produced an answer is worth keeping, and a scan-all that
        # reused cached states still has to hand the user the whole picture.
        if result_rc == 0 and not result.get("timed_out") and item_for_cache and covered_states:
            try:
                fresh = _iteminfo_read_rows(output_file)
                # Only the states this run actually scanned may be filed from
                # its output. A state served from cache was excluded from the
                # scan, so 'fresh' holds nothing for it -- filing it anyway
                # would overwrite good cached rows with an empty list.
                scanned_states = [s for s in covered_states if s not in reused_states]
                if cached_rows:
                    # States answered from cache were excluded from the scan, so
                    # their rows exist nowhere else in this result.
                    _iteminfo_write_rows(output_file, fresh + cached_rows)
                stored = _itemscan_cache.put_rows_by_state(
                    item_for_cache, fresh,
                    itemscan_cache.store_state_map(_iteminfo_stores_by_state()),
                    scanned_states,
                )
                app.logger.info(
                    "[ITEMINFO_WEB] cached %s across %d state(s); merged %d cached row(s)",
                    item_for_cache, stored, len(cached_rows),
                )
            except Exception:
                app.logger.exception("[ITEMINFO_WEB] could not cache scan results")

        if result_rc != 0:
            stderr = (result.get("stderr") or "")[:600]
            _set_scan_job(
                job_id,
                status="failed",
                error=stderr or "Lookup failed",
                completed_at=time.time(),
                telemetry=result,
            )
            log_user_activity(
                source="web",
                action="iteminfo_job_failed",
                user_id=uid,
                username=job.get("username", ""),
                details={"job_id": job_id, "stderr": stderr, **(job.get("action_details") or {})},
            )
            return

        browser_fallback_enabled = (
            os.getenv("ITEMINFO_BROWSER_FALLBACK", "1").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        failed_pair_count = _scanner_failed_pair_count(failed_pairs_file)
        if (
            browser_fallback_enabled
            and "--browser" not in cmd
            and (job.get("scan_all") or job.get("state"))
            and failed_pair_count > 0
        ):
            fallback_output_file = make_runtime_file_path(
                prefix=f"clearance_items_{job_id}.browser_fallback",
                suffix=".jsonl",
                namespace="web_iteminfo",
            )
            fallback_summary_file = make_runtime_file_path(
                prefix=f"clearance_items_{job_id}.browser_fallback.summary",
                suffix=".json",
                namespace="web_iteminfo",
            )
            fallback_failed_pairs_file = make_runtime_file_path(
                prefix=f"clearance_items_{job_id}.browser_fallback.failed_pairs",
                suffix=".json",
                namespace="web_iteminfo",
            )
            browser_count = max(1, int(job.get("browser_count") or 1))
            fallback_cmd = [
                sys.executable,
                job.get("script_path") or os.path.join(BASE_DIR, "itemsearchworking.py"),
                "--item", str(job.get("searchterm") or ""),
                "--user-id", f"{uid}.browser_fallback",
                "--out", fallback_output_file,
                "--summary-out", fallback_summary_file,
                "--failed-pairs-out", fallback_failed_pairs_file,
                "--pairs-file", failed_pairs_file,
                "--browser",
                "--multi-browser", str(browser_count),
            ]
            if job.get("scan_all"):
                fallback_cmd.append("--scan-all")
                fallback_cmd += [
                    "--browser-batch-size",
                    str(max(1, int(os.getenv("ITEMINFO_WEB_SCANALL_BROWSER_BATCH_SIZE", "12")))),
                    "--browser-batch-delay",
                    str(max(0.0, float(os.getenv("ITEMINFO_WEB_SCANALL_BROWSER_BATCH_DELAY", "0.5")))),
                    "--browser-batch-jitter",
                    str(max(0.0, float(os.getenv("ITEMINFO_WEB_SCANALL_BROWSER_BATCH_JITTER", "0.25")))),
                ]
            else:
                fallback_cmd += ["--state", str(job.get("state") or "").lower()]

            fallback_lease = None
            fallback_result = None
            try:
                strict_scan_all = "--scan-all" in fallback_cmd
                requested_browsers = max(2 if strict_scan_all else 1, command_requested_browsers(fallback_cmd))
                fallback_lease = _web_capacity_manager.acquire_blocking(
                    user_id=uid,
                    requested_slots=requested_browsers,
                    timeout_secs=min(float(timeout), 240.0),
                    allow_partial=not strict_scan_all,
                )
                fallback_cmd = with_multi_browser(fallback_cmd, fallback_lease.slots)
                app.logger.warning(
                    "[ITEMINFO_WEB] API pass left %s pair(s) unresolved; running browser fallback for job=%s",
                    failed_pair_count,
                    job_id,
                )
                fallback_result = run_managed_subprocess(cmd=fallback_cmd, timeout=timeout, cwd=BASE_DIR)
                if int(fallback_result.get("returncode") or 0) == 0 and not fallback_result.get("timed_out"):
                    appended = _append_jsonl_unique(output_file, fallback_output_file)
                    app.logger.info("[ITEMINFO_WEB] browser fallback appended %s recovered record(s) for job=%s", appended, job_id)
                else:
                    app.logger.warning(
                        "[ITEMINFO_WEB] browser fallback did not complete cleanly for job=%s rc=%s timed_out=%s stderr=%s",
                        job_id,
                        fallback_result.get("returncode"),
                        fallback_result.get("timed_out"),
                        (fallback_result.get("stderr") or "")[:600],
                    )
                result["browser_fallback"] = {
                    "returncode": fallback_result.get("returncode"),
                    "timed_out": bool(fallback_result.get("timed_out")),
                    "allocated_browser_slots": fallback_lease.slots if fallback_lease else 0,
                }
            except TimeoutError:
                app.logger.warning("[ITEMINFO_WEB] browser fallback timed out waiting for capacity for job=%s", job_id)
            finally:
                if fallback_lease:
                    _web_capacity_manager.release(
                        fallback_lease,
                        (fallback_result or {}).get("max_rss_bytes", 0) or 0,
                    )
                cleanup_runtime_artifacts([fallback_output_file, fallback_summary_file, fallback_failed_pairs_file])

        waited = 0.0
        while waited < 10.0:
            if os.path.exists(output_file) and os.path.getsize(output_file) > 0:
                break
            time.sleep(0.1)
            waited += 0.1
        else:
            _set_scan_job(job_id, status="failed", error="No data produced", completed_at=time.time(), telemetry=result)
            log_user_activity(
                source="web",
                action="iteminfo_job_failed",
                user_id=uid,
                username=job.get("username", ""),
                details={"job_id": job_id, "reason": "no_data_produced", **(job.get("action_details") or {})},
            )
            return

        try:
            output_size = os.path.getsize(output_file)
        except OSError:
            output_size = 0
        if output_size > _ITEMINFO_WEB_MAX_JSONL_BYTES:
            _set_scan_job(
                job_id,
                status="failed",
                error=(
                    f"Scan output too large ({output_size} bytes). "
                    "Narrow scope (store/state) and try again."
                ),
                completed_at=time.time(),
                telemetry=result,
            )
            return

        items = []
        with open(output_file) as f:
            for line in f:
                if len(items) >= _ITEMINFO_WEB_MAX_ROWS:
                    _set_scan_job(
                        job_id,
                        status="failed",
                        error=(
                            f"Scan produced too many rows (>{_ITEMINFO_WEB_MAX_ROWS}). "
                            "Narrow scope (store/state) and try again."
                        ),
                        completed_at=time.time(),
                        telemetry=result,
                    )
                    return
                try:
                    items.append(json.loads(line))
                except json.JSONDecodeError:
                    continue

        store_city_map = get_store_city_map()
        for item in items:
            sid = str(item.get("storeId", ""))
            item["city"] = store_city_map.get(sid, "")

        items = _apply_iteminfo_filters(
            items,
            clearance_only=bool(job["clearance_only"]),
            sort_stock=bool(job["sort_stock"]),
            sort_price=bool(job["sort_price"]),
        )
        _annotate_watched(items, uid)
        _set_scan_job(
            job_id,
            status="completed",
            result=items,
            error=None,
            completed_at=time.time(),
            telemetry=result,
        )
        log_user_activity(
            source="web",
            action="iteminfo_job_completed",
            user_id=uid,
            username=job.get("username", ""),
            details={"job_id": job_id, "result_count": len(items), **(job.get("action_details") or {})},
        )
    except Exception as e:
        _set_scan_job(job_id, status="failed", error=str(e), completed_at=time.time())
        log_user_activity(
            source="web",
            action="iteminfo_job_failed",
            user_id=uid,
            username=job.get("username", ""),
            details={"job_id": job_id, "reason": str(e), **(job.get("action_details") or {})},
        )
    except BaseException as e:
        app.logger.exception("[ITEMINFO_WEB] fatal scan worker error for job %s", job_id)
        _set_scan_job(
            job_id,
            status="failed",
            error=f"Fatal worker error: {type(e).__name__}",
            completed_at=time.time(),
        )
        log_user_activity(
            source="web",
            action="iteminfo_job_failed",
            user_id=uid,
            username=job.get("username", ""),
            details={"job_id": job_id, "reason": f"fatal:{type(e).__name__}", **(job.get("action_details") or {})},
        )
    finally:
        if lease:
            _web_capacity_manager.release(lease, (result or {}).get("max_rss_bytes", 0) or 0)
        cleanup_runtime_artifacts([output_file, summary_file, failed_pairs_file])
        release_scan_lock(uid)


@app.route("/iteminfo-web", methods=["GET", "POST"])
@login_required
def iteminfo_web():
    user = session["user"]
    uid = user["id"]
    tier = user_tier()
    app.logger.info(f"[ITEMINFO_WEB] user={user['username']} id={uid} tier={tier} roles={session.get('roles')}")

    if request.method == "GET":
        return redirect(url_for("products"))

    if request.is_json:
        data = request.get_json() or {}
        searchterm = data.get("searchterm", "").strip()
        scan_all = bool(data.get("scan_all"))
        use_state = bool(data.get("use_state"))
        state = data.get("state", "").strip() or None
        storeid = data.get("storeid", "").strip() or None
        clearance_only = bool(data.get("clearance_only"))
        sort_stock = bool(data.get("sort_stock"))
        sort_price = bool(data.get("sort_price"))
    else:
        f = request.form
        searchterm = f.get("searchterm", "").strip()
        scan_all = f.get("scan_all") in ("on", "true", "1")
        use_state = f.get("use_state") in ("on", "true", "1")
        state = f.get("state", "").strip() or None
        storeid = f.get("storeid", "").strip() or None
        clearance_only = f.get("clearance_only") in ("on", "true", "1")
        sort_stock = f.get("sort_stock") in ("on", "true", "1")
        sort_price = f.get("sort_price") in ("on", "true", "1")

    if use_state and not state and storeid:
        state = storeid
        storeid = None

    if state:
        state = state.strip().upper()
        if not re.fullmatch(r"[A-Z]{2}", state):
            return jsonify(error="State must be a 2-letter code (e.g., NY)"), 400

    if not searchterm.isdigit():
        return jsonify(error="Item ID must be numeric"), 400
    if storeid and not storeid.isdigit():
        return jsonify(error="Store ID must be numeric"), 400
    if not (scan_all or state or storeid):
        return jsonify(error="Select scan_all, state, or storeid"), 400

    settings = runtime_limit_config()
    infinite_scans_enabled = bool(settings.get("infinite_scans_enabled"))
    scanall_enabled = bool(settings.get("scanall_enabled"))
    if not infinite_scans_enabled:
        if tier == "none":
            return jsonify(error="No lookup permissions"), 403
        if scan_all and not scanall_enabled:
            return jsonify(error="Scan-all is currently disabled by admin policy"), 403
        if tier != "admin":
            if scan_all and tier not in ("national", "unlimited"):
                return jsonify(error="National scan not allowed"), 403
            if state and tier not in ("state", "national", "unlimited"):
                return jsonify(error="State scan not allowed"), 403

    daily = get_usage_counts(uid, period="daily")
    if tier in ("admin", "national", "unlimited"):
        limit_state, limit_scanall = (
            int(settings["national_iteminfo_state_limit"]),
            int(settings["national_iteminfo_scanall_limit"]),
        )
        cooldown_secs = int(settings["national_iteminfo_cooldown"])
    elif tier == "state":
        limit_state, limit_scanall = (
            int(settings["state_iteminfo_state_limit"]),
            int(settings["state_iteminfo_scanall_limit"]),
        )
        cooldown_secs = int(settings["state_iteminfo_cooldown"])
    else:
        limit_state, limit_scanall = (
            int(settings["basic_iteminfo_state_limit"]),
            int(settings["basic_iteminfo_scanall_limit"]),
        )
        cooldown_secs = int(settings["basic_iteminfo_cooldown"])

    def cap(x): return float("inf") if x < 0 else x

    if tier != "admin" and not infinite_scans_enabled:
        if state and daily["state"] >= cap(limit_state):
            return jsonify(error="State lookup limit reached"), 403
        if scan_all and daily["scanall"] >= cap(limit_scanall):
            return jsonify(error="Scan-all lookup limit reached"), 403
        if cooldown_secs > 0:
            row = get_db().execute(
                "SELECT ts FROM iteminfo_log WHERE user_id=? ORDER BY ts DESC LIMIT 1",
                (uid,),
            ).fetchone()
            if row and row["ts"]:
                try:
                    last_ts_raw = str(row["ts"]).replace("Z", "+00:00")
                    last_ts = datetime.fromisoformat(last_ts_raw)
                except Exception:
                    last_ts = None
                if last_ts:
                    elapsed = (datetime.utcnow() - last_ts.replace(tzinfo=None)).total_seconds()
                    if elapsed < cooldown_secs:
                        return jsonify(error=f"Cooldown active. Try again in {int(cooldown_secs - elapsed)}s"), 429

    if not acquire_scan_lock(uid):
        return jsonify(error="Another scan is already running for your account. Please wait for it to finish."), 409

    try:
        script_candidates = [
            os.path.join(BASE_DIR, "itemsearchworking.py"),
            os.path.join(BASE_DIR, "itemsearch.py"),
            os.path.join(BASE_DIR, "scripts", "itemsearch.py"),
        ]
        script_path = next((p for p in script_candidates if os.path.exists(p)), None)
        if not script_path:
            app.logger.error("[ITEMINFO_WEB] itemsearch script not found in %s", script_candidates)
            release_scan_lock(uid)
            return jsonify(error="Server misconfiguration: search script missing"), 500

        lookup_type = "scanall" if scan_all else ("state" if state else "store")
        db = get_db()
        db.execute(
            "INSERT INTO iteminfo_log (user_id,lookup_type,ts) VALUES (?,?,?)",
            (uid, lookup_type, datetime.utcnow().isoformat()),
        )
        db.commit()

        run_id = f"web.{uid}.{searchterm}.{uuid.uuid4().hex}"
        output_file = make_runtime_file_path(prefix=f"clearance_items_{run_id}", suffix=".jsonl", namespace="web_iteminfo")
        summary_file = make_runtime_file_path(prefix=f"clearance_items_{run_id}.summary", suffix=".json", namespace="web_iteminfo")
        failed_pairs_file = make_runtime_file_path(prefix=f"clearance_items_{run_id}.failed_pairs", suffix=".json", namespace="web_iteminfo")
        cmd = [
            sys.executable, script_path,
            "--item", searchterm,
            "--user-id", run_id,
            "--out", output_file,
            "--summary-out", summary_file,
            "--failed-pairs-out", failed_pairs_file,
        ]
        if scan_all:
            cmd.append("--scan-all")
        elif state:
            cmd += ["--state", state.lower()]
        else:
            cmd += ["--storeid", storeid]

        mb_val = os.getenv("ITEMINFO_WEB_MULTI_BROWSER", "20")
        try:
            mb_int = int(mb_val)
        except Exception:
            mb_int = 20
        if scan_all:
            mb_int = max(2, mb_int)
        else:
            mb_int = max(1, mb_int)

        force_web_browser = (
            os.getenv(
                "ITEMINFO_WEB_FORCE_BROWSER",
                os.getenv("ITEMINFO_FORCE_BROWSER", os.getenv("ITEMINFO_WEB_BROWSER", "0")),
            ).strip().lower()
            in ("1", "true", "yes", "on")
        )
        if force_web_browser and (scan_all or state):
            cmd.append("--browser")
            cmd += ["--multi-browser", str(mb_int)]
            if scan_all:
                cmd += [
                    "--browser-batch-size",
                    str(max(1, int(os.getenv("ITEMINFO_WEB_SCANALL_BROWSER_BATCH_SIZE", "12")))),
                    "--browser-batch-delay",
                    str(max(0.0, float(os.getenv("ITEMINFO_WEB_SCANALL_BROWSER_BATCH_DELAY", "0.5")))),
                    "--browser-batch-jitter",
                    str(max(0.0, float(os.getenv("ITEMINFO_WEB_SCANALL_BROWSER_BATCH_JITTER", "0.25")))),
                ]
        elif storeid:
            cmd.append("--no-auto-cookie")

        timeout_secs = _web_iteminfo_timeout_secs(scan_all=scan_all, state=state)
        job_id = uuid.uuid4().hex
        _cleanup_old_scan_results()
        _set_scan_job(
            job_id,
            status="queued",
            user_id=uid,
            queued_at=time.time(),
            started_at=None,
            completed_at=None,
            result=None,
            error=None,
        )
        action_details = {
            "item_id": searchterm,
            "lookup_type": lookup_type,
            "state": state or "",
            "storeid": storeid or "",
            "scan_all": bool(scan_all),
            "clearance_only": bool(clearance_only),
            "sort_stock": bool(sort_stock),
            "sort_price": bool(sort_price),
        }
        log_user_activity(
            source="web",
            action="iteminfo_request_queued",
            user_id=uid,
            username=user["username"],
            details={"job_id": job_id, **action_details},
        )
        future = _scan_executor.submit(
            _run_iteminfo_job,
            job_id,
            {
                "uid": uid,
                "username": user["username"],
                "cmd": cmd,
                "output_file": output_file,
                "summary_file": summary_file,
                "failed_pairs_file": failed_pairs_file,
                "script_path": script_path,
                "searchterm": searchterm,
                "scan_all": bool(scan_all),
                "state": state or "",
                "browser_count": mb_int,
                "timeout": timeout_secs,
                "clearance_only": clearance_only,
                "sort_stock": sort_stock,
                "sort_price": sort_price,
                "action_details": action_details,
            },
        )
        future.add_done_callback(lambda fut, jid=job_id, user_id=uid: _on_scan_future_done(jid, user_id, fut))
        return jsonify(job_id=job_id, status="queued"), 202
    except Exception as e:
        release_scan_lock(uid)
        app.logger.exception("[ITEMINFO_WEB] failed to queue lookup: %s", e)
        return jsonify(error="Failed to queue lookup"), 500


@app.route("/iteminfo-web/jobs/<job_id>", methods=["GET"])
@login_required
def iteminfo_web_job_status(job_id: str):
    _cleanup_old_scan_results()
    uid = session["user"]["id"]
    with _scan_results_lock:
        job = _scan_results.get(job_id)
    if not job:
        return jsonify(error="Job not found"), 404
    if job.get("user_id") != uid:
        return jsonify(error="Job not found"), 404

    payload = {
        "job_id": job_id,
        "status": job.get("status", "queued"),
    }
    if payload["status"] == "completed":
        rows = job.get("result")
        if rows is None:
            payload["result"] = []
            payload["result_count"] = int(job.get("result_count") or 0)
        else:
            payload["result"] = rows
            payload["result_count"] = len(rows)
            with _scan_results_lock:
                current = _scan_results.get(job_id)
                if current is not None and current.get("status") == "completed":
                    current["result_count"] = len(rows)
                    current["result"] = None
                    current["result_consumed_at"] = time.time()
    elif payload["status"] in ("failed", "timed_out"):
        payload["error"] = job.get("error") or "Lookup failed"
    return jsonify(payload), 200


# ─── Monitor‐item endpoint ───────────────────────────────────────────────
@app.route("/monitor_item", methods=["POST", "DELETE"])
@login_required
def monitor_item():
    data     = request.get_json() or {}
    user_id  = session["user"]["id"]
    username = (session.get("user") or {}).get("username", "")
    item_id  = data.get("itemId")
    store_id = data.get("storeId")
    if not item_id or not store_id:
        return jsonify(error="Missing itemId or storeId"), 400

    if request.method == "DELETE":
        con = sqlite3.connect(DB_PATH)
        cur = con.cursor()
        try:
            cur.execute(
                "DELETE FROM watchlist WHERE user_id=? AND item_id=? AND store_id=?",
                (user_id, item_id, store_id)
            )
            con.commit()
            log_user_activity(
                source="web",
                action="watch_remove",
                user_id=user_id,
                username=username,
                details={"item_id": item_id, "store_id": store_id},
            )
            return jsonify(success=True), 200
        except Exception as e:
            return jsonify(error=str(e)), 500
        finally:
            con.close()

    # Extract all fields
    brand_name      = data.get("brandName","")
    product_label   = data.get("productLabel","")
    item_url        = data.get("itemUrl","")
    image_url       = data.get("imageUrl","")
    upc             = data.get("upc","")
    store_zip_code  = data.get("storeZipCode","")
    original_price  = data.get("value",None)
    dollar_off      = data.get("dollarOff",None)
    percentage_off  = data.get("percentageOff",None)
    clearance_price = data.get("clearanceValue",None)
    in_store_stock  = data.get("inStoreStock",None)
    aisle           = data.get("AisleBay",{}).get("Aisle")
    bay             = data.get("AisleBay",{}).get("Bay")
    location_desc   = data.get("AisleBay",{}).get("Location Description")

    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    try:
        # Prevent duplicates
        cur.execute("""
          SELECT 1 FROM watchlist
           WHERE user_id=? AND item_id=? AND store_id=?
        """,(user_id,item_id,store_id))
        if cur.fetchone():
            return jsonify(error="Already on your watch list"),400

        # Insert record
        cur.execute("""
          INSERT INTO watchlist (
            user_id,item_id,store_id,
            brand_name,product_label,item_url,image_url,upc,
            store_zip_code,original_price,dollar_off,percentage_off,
            clearance_price,in_store_stock,
            aisle,bay,location_desc,last_notified
          ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,(
          user_id,item_id,store_id,
          brand_name,product_label,item_url,image_url,upc,
          store_zip_code,original_price,dollar_off,percentage_off,
          clearance_price,in_store_stock,
          aisle,bay,location_desc,
          datetime.utcnow().isoformat()
        ))
        con.commit()
        log_user_activity(
            source="web",
            action="watch_add",
            user_id=user_id,
            username=username,
            details={"item_id": item_id, "store_id": store_id},
        )
        return jsonify(success=True),200

    except Exception as e:
        return jsonify(error=str(e)),500
    finally:
        con.close()



def fetch_wdtable_data(store_ids):
    """
    Serve the third-party clearance feed, if this deployment ships it.

    The implementation lives in the optional ``deals_feed`` module,
    which is deliberately not part of this repository: it queries a commercial
    site that is not Home Depot, and a public repo is not the place to
    distribute the request shape it needs. Without that module the /deals route
    answers 503 and every other feature is unaffected.
    """
    if _fetch_wdtable_data_impl is None:
        abort(503, description="Deals feed is not configured on this server.")
    return _fetch_wdtable_data_impl(store_ids)




@app.route("/deals", methods=["GET", "POST"])
def deals():
    user = session.get("user")
    if not user:
        return render_template("member_only.html"), 403

    # Your current user ID (string)
    user_id   = str(user["id"])
    # Form inputs
    stores_str = request.values.get("stores", "").strip()
    zip_code   = request.values.get("zip_code", "").strip()

    # 1) Parse any manual store IDs. Some clients send retailer labels with ZIP
    # lookups; ignore those labels instead of warning when ZIP fallback can run.
    raw_store_tokens = [token.strip() for token in stores_str.split(",") if token.strip()]
    ignored_retailer_tokens = {
        "hd",
        "home depot",
        "homedepot",
        "the home depot",
        "lowes",
        "lowe's",
        "lowes home improvement",
        "lowe's home improvement",
    }
    normalized_retailer_tokens = {
        token.casefold().replace("\u2019", "'") for token in ignored_retailer_tokens
    }
    invalid_store_tokens = [
        token for token in raw_store_tokens
        if not token.isdigit()
        and not (
            zip_code
            and token.casefold().replace("\u2019", "'") in normalized_retailer_tokens
        )
    ]
    store_ids = [token for token in raw_store_tokens if token.isdigit()][:8]
    log_user_activity(
        source="web",
        action="deals_lookup",
        user_id=user_id,
        username=user.get("username", ""),
        details={
            "zip_code": zip_code,
            "store_ids": store_ids,
            "invalid_store_tokens": invalid_store_tokens[:8],
        },
    )

    if invalid_store_tokens:
        app.logger.warning(
            "deals lookup received invalid store tokens from user %s: %s",
            user_id,
            invalid_store_tokens[:8],
        )
        flash("❌ Store IDs must be numbers separated by commas.", "warning")

    # 2) If they provided a ZIP and no manual stores, look up nearest 8 stores
    if zip_code and not store_ids:
        output_file = make_runtime_file_path(
            prefix=f"store_search_output_{user_id}",
            suffix=".json",
            namespace="web_iteminfo",
        )
        lookup_ok = False
        try:
            # note: find_stores.py expects <user_id> <zip_code> [output_path]
            proc = run_managed_subprocess(
                cmd=[sys.executable, "find_stores.py", user_id, zip_code, output_file],
                timeout=30,
                cwd=BASE_DIR,
            )
            proc_rc_raw = proc.get("returncode", -1)
            proc_rc = int(proc_rc_raw) if proc_rc_raw is not None else -1
            if proc.get("timed_out"):
                app.logger.error("find_stores timed out")
                flash("❌ Store lookup timed out. Please try again.", "warning")
            elif proc_rc != 0:
                app.logger.error(f"find_stores error: {proc.get('stderr', '')}")
                flash("❌ Error finding nearest stores.", "danger")
            else:
                lookup_ok = True
        except Exception as e:
            app.logger.error(f"find_stores failed: {e}")
            flash("❌ Store lookup timed out. Please try again.", "warning")
        else:
            # Read the JSON the script wrote
            if lookup_ok:
                if os.path.exists(output_file):
                    try:
                        with open(output_file, "r") as f:
                            data = json.load(f)
                        # extract IDs and cap at 8
                        store_ids = [str(s["storeId"]) for s in data.get("stores", [])][:8]
                    except Exception as e:
                        app.logger.error(f"Error parsing {output_file}: {e}")
                        flash("❌ Could not parse store data.", "warning")
                    finally:
                        cleanup_runtime_artifacts([output_file])
                else:
                    flash("❌ No stores found for that ZIP code.", "warning")
        cleanup_runtime_artifacts([output_file])

    # 3) Fetch deals if we have any store IDs
    try:
        deals_data = fetch_wdtable_data(store_ids) if store_ids else None
    except SystemExit:
        flash("❌ Invalid store selection for deals lookup.", "warning")
        deals_data = []
    except HTTPException:
        flash("❌ Invalid store selection for deals lookup.", "warning")
        deals_data = []
    except RuntimeError as e:
        app.logger.warning("deals lookup unavailable for %s: %s", store_ids, e)
        flash("❌ Deals lookup is temporarily unavailable because the external source changed. Please try again later.", "warning")
        deals_data = []
    except Exception as e:
        app.logger.error(f"Unexpected error fetching deals for {store_ids}: {e}")
        abort(500)

    # 4) Render, passing both selected_stores and zip_code back for the form
    return render_template(
        "deals.html",
        user=user,
        deals=deals_data,
        selected_stores=store_ids,
        zip_code=zip_code
    )



@app.template_filter()
def discount_class(value):
    try:
        d = int(value)
    except:
        d = 0
    if d >= 75: return 'high-discount'
    if d >= 60: return 'medium-discount'
    if d >   0: return 'low-discount'
    return 'no-discount'



@app.route('/clearwatch', methods=['POST'])
@login_required
def clearwatch():
    user = session.get("user") or {}
    db = get_db()
    db.execute("DELETE FROM watchlist WHERE user_id=?", (session['user']['id'],))
    db.commit()
    log_user_activity(
        source="web",
        action="clearwatch",
        user_id=str(user.get("id", "")),
        username=str(user.get("username", "")),
    )
    return jsonify(status='ok')


@app.route("/<filename>.json")
@login_required
def serve_generated_json(filename):
    safe_name = f"{filename}.json"
    full_path = os.path.join(OUTPUT_DIR, safe_name)
    if os.path.isfile(full_path):
        return send_from_directory(OUTPUT_DIR, safe_name)
    abort(404)

@app.route("/static/<path:filename>")
def static_files(filename):
    return send_from_directory(app.static_folder, filename)

@app.route("/output/<path:filename>")
@login_required
def output_files(filename):
    full = os.path.join(OUTPUT_DIR, filename)
    if os.path.isfile(full):
        return send_from_directory(OUTPUT_DIR, filename)
    abort(404)

@app.route('/hdloc')
def hdloc():
    return render_template('hdloc.html')

@app.route('/all_hd_stores_us.json')
def all_hd_stores_us():
    path = os.path.join(TEMPLATES_DIR, 'all_hd_stores_us.json')
    if os.path.isfile(path):
        return send_from_directory(TEMPLATES_DIR, 'all_hd_stores_us.json')
    abort(404)

@app.route("/<path:slug>")
def handle_slug(slug):
    # strip any trailing comma
    slug = slug.rstrip(",/")

    user = session.get("user")
    # 1) Multi-UUID case: if there’s a comma, spin up the SPA shell
    if "," in slug:
        if not user:
            return render_template("member_only.html"), 403
        # index.html’s JS will parse window.location.pathname,
        # split on commas, and fetch each `<id>.json`
        return render_template("index.html", user=user)

    # 2) Single-UUID case: look for OUTPUT_DIR/<slug>.json
    json_path = os.path.join(OUTPUT_DIR, f"{slug}.json")
    if os.path.isfile(json_path):
        if not user:
            return render_template("member_only.html"), 403
        with open(json_path) as f:
            product = json.load(f)
        # legacy single-product view
        return render_template("index.html", product=product, user=user)

    # 3) Not logged in → member_only
    if not user:
        return render_template("member_only.html"), 403

    # 4) No such run → 404
    abort(404)

# Error handlers
for code in (400, 403, 404, 500):
    @app.errorhandler(code)
    def handle_error(e, code=code):
        return render_template(f"{code}.html"), code

# Run

def _warn_if_proxy_trust_is_open() -> None:
    """
    Say out loud that forwarded-IP headers are being taken on trust.

    With TRUSTED_PROXY_CIDRS unset, anything that can reach the port can claim
    any client address, which makes the rate limiter and the IP blocklist
    advisory rather than enforcing. That is the right default (see the note on
    TRUSTED_PROXY_NETWORKS) but it should not be a silent one.
    """
    if TRUSTED_PROXY_NETWORKS:
        app.logger.info(
            "[SECURITY] trusting forwarded client IPs only from %d configured network(s)",
            len(TRUSTED_PROXY_NETWORKS),
        )
        return
    if not SECURITY_ENABLE_IP_GUARD:
        return
    app.logger.warning(
        "[SECURITY] TRUSTED_PROXY_CIDRS is unset, so CF-Connecting-IP / X-Forwarded-For "
        "are trusted from any peer. If this port is reachable without going through your "
        "CDN, the rate limiter and IP blocklist can be bypassed by spoofing those headers. "
        "Set TRUSTED_PROXY_CIDRS to your edge's ranges (https://www.cloudflare.com/ips/)."
    )


def start_servers():
    """
    Launch two servers:
     - (optional) HTTP on port 80 if you ever need it
     - HTTPS on port PORT_HTTPS, using Let’s Encrypt cert files
    """
    # If you ever want to run plain HTTP on port 80, you could uncomment the block below.
    # But since Let’s Encrypt is already done, and you only care about 443 → 8023,
    # you can omit the HTTP server entirely or leave it commented out.

    # port_http = 80
    # http_srv = make_server("0.0.0.0", port_http, app)
    # http_thread = threading.Thread(target=http_srv.serve_forever, daemon=True)
    # http_thread.start()
    # app.logger.info(f"HTTP server listening on port {port_http}")

    # ─── HTTPS server using Let’s Encrypt certs ─────────────────────────────
    # Make sure your environment variable PORT_HTTPS (or PORT) matches the internal port
    # you forwarded from 443 on your router. In your case, that was 8023.
    # config.py requires PORT to be set, so this fallback is unreachable in
    # practice; it read 8023 (one deployment's router forward) while
    # flask_app's other PORT read and .env.example both said 5000.
    _warn_if_proxy_trust_is_open()
    port_https = int(os.getenv("PORT_HTTPS", os.getenv("PORT", "5000")))
    # Always run threaded so one slow request cannot block all traffic.
    threaded_server = True
    listen_backlog = max(128, int(os.getenv("WEB_SERVER_LISTEN_BACKLOG", "1024")))
    ThreadedWSGIServer.request_queue_size = listen_backlog

    # Absolute paths to the LE-issued certificate and private key, configurable
    ssl_cert = os.getenv("SSL_CERT_PATH", "")
    ssl_key = os.getenv("SSL_KEY_PATH", "")
    if os.path.exists(ssl_cert) and os.path.exists(ssl_key):
        https_srv = make_server(
            "0.0.0.0",
            port_https,
            app,
            ssl_context=(ssl_cert, ssl_key),
            threaded=threaded_server,
            request_handler=QuietWSGIRequestHandler,
        )
        app.logger.info(
            "HTTPS server listening on port %s (threaded=%s backlog=%s)",
            port_https,
            threaded_server,
            listen_backlog,
        )
    else:
        app.logger.warning(
            "SSL cert/key not found, starting without TLS on port %s; TLS clients may appear as malformed 400 probes.",
            port_https,
        )
        https_srv = make_server(
            "0.0.0.0",
            port_https,
            app,
            threaded=threaded_server,
            request_handler=QuietWSGIRequestHandler,
        )
        app.logger.info(
            "HTTP server (no TLS) listening on port %s (threaded=%s backlog=%s)",
            port_https,
            threaded_server,
            listen_backlog,
        )

    # Ensure worker threads do not block shutdown and reduce keep-alive stalls.
    try:
        https_srv.daemon_threads = True
    except Exception:
        pass

    serve_poll = max(0.1, float(os.getenv("WEB_SERVER_POLL_INTERVAL_SECS", "0.5")))
    try:
        https_srv.serve_forever(poll_interval=serve_poll)
    finally:
        try:
            https_srv.server_close()
        except Exception:
            pass

if __name__ == "__main__":
    start_servers()
