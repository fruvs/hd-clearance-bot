import os, json, io, shutil, logging, asyncio, statistics, time, uuid, random, sys, threading, socket
from pathlib import Path
import gzip
from datetime import datetime
from zoneinfo import ZoneInfo
from collections import defaultdict
import re
import discord
import aiohttp
import urllib.parse
from discord.ext import commands, tasks
from discord import app_commands, TextStyle
import httpx
from functools import wraps
from discord import Embed, Color, ButtonStyle
from discord.ui import View, Button
from utils import (
    safe_followup_send, edit_embed_safe, validate_numeric_input,
    get_user_tier, get_db, get_current_week_start,
    cleanup_runtime_artifacts, make_runtime_file_path,
    run_managed_subprocess_async, run_script_async as utils_run_script_async,
    reap_orphan_scan_processes,
)
from browser_capacity import BrowserCapacityManager, command_requested_browsers, with_multi_browser
from scan_scheduler import AdaptiveScanScheduler
import auto_deals
import result_cache
import transport_health

# Re-exported for main.py, which reads bot.TOKEN to call bot.run(). Without it
# startup died on AttributeError before the bot ever connected. Linters cannot
# see the cross-module attribute read, hence the explicit alias and the noqa.
from config import TOKEN as TOKEN  # noqa: F401
from scan_limits import ScanRateLimiter
from config import SCANALL_ENABLED_DEFAULT, ITEMINFO_HEAVY_DESIRED_BROWSERS, ADMIN, Basic_GETDEALS_WEEKLY_LIMIT, state_GETDEALS_WEEKLY_LIMIT, National_GETDEALS_WEEKLY_LIMIT, Basic_ITEMINFO_COOLDOWN, Basic_ITEMINFO_STATE_DAILY_LIMIT, Basic_ITEMINFO_SCANALL_DAILY_LIMIT, state_ITEMINFO_COOLDOWN, state_ITEMINFO_STATE_WEEKLY_LIMIT, state_ITEMINFO_SCANALL_WEEKLY_LIMIT, National_ITEMINFO_COOLDOWN, National_ITEMINFO_STATE_WEEKLY_LIMIT, National_ITEMINFO_SCANALL_WEEKLY_LIMIT, BASE_DIR, OUTPUT_DIR, script_path
GETDEALS_QUEUE_MAX_SIZE = int(os.getenv("GETDEALS_QUEUE_MAX_SIZE", "75"))
pending_requests   = asyncio.Queue(maxsize=max(1, GETDEALS_QUEUE_MAX_SIZE))
active_getdeals    = set()   # your get‐deals tracker
GETDEALS_QUEUE_WORKERS = int(
    os.getenv(
        "GETDEALS_QUEUE_WORKERS",
        str(max(2, min(8, max(1, (os.cpu_count() or 8) // 2)))),
    )
)
_queue_processors_started = False
_queue_tasks = []
_capacity_manager = BrowserCapacityManager()
_scan_scheduler = AdaptiveScanScheduler(_capacity_manager)
_last_orphan_reap_at = 0.0
ORPHAN_SCAN_REAP_INTERVAL_SECS = int(os.getenv("ORPHAN_SCAN_REAP_INTERVAL_SECS", "120"))
ORPHAN_SCAN_MAX_AGE_SECS = int(os.getenv("ORPHAN_SCAN_MAX_AGE_SECS", "1800"))
_watchlist_health_lock = threading.Lock()
_watchlist_health = {
    "status": "startup",
    "supervision_enabled": False,
    "updated_monotonic": time.monotonic(),
    "last_tick_started_monotonic": None,
    "last_tick_completed_monotonic": None,
    "last_tick_jitter_secs": 0.0,
    "last_tick_watch_entries": 0,
    "last_tick_unique_queries": 0,
    "last_error": None,
}
WATCHLIST_DM_MAX_ATTEMPTS = max(1, int(os.getenv("WATCHLIST_DM_MAX_ATTEMPTS", "6")))
WATCHLIST_DM_RETRY_BASE_SECONDS = max(
    0.5, float(os.getenv("WATCHLIST_DM_RETRY_BASE_SECONDS", "2.0"))
)
WATCHLIST_DM_RETRY_CAP_SECONDS = max(
    WATCHLIST_DM_RETRY_BASE_SECONDS,
    float(os.getenv("WATCHLIST_DM_RETRY_CAP_SECONDS", "15.0")),
)


def _update_watchlist_health(status: str, **fields) -> None:
    payload = {
        "status": status,
        "updated_monotonic": time.monotonic(),
    }
    payload.update(fields)
    with _watchlist_health_lock:
        _watchlist_health.update(payload)


def get_watchlist_health() -> dict:
    with _watchlist_health_lock:
        return dict(_watchlist_health)


def _maybe_reap_orphan_scan_processes() -> None:
    global _last_orphan_reap_at
    now = time.time()
    if (now - _last_orphan_reap_at) < max(30, ORPHAN_SCAN_REAP_INTERVAL_SECS):
        return
    _last_orphan_reap_at = now
    try:
        killed = reap_orphan_scan_processes(max_age_secs=ORPHAN_SCAN_MAX_AGE_SECS)
        if killed:
            logging.warning("Reaped %d orphaned scanner python process(es)", killed)
    except Exception:
        logging.exception("Failed orphan-scan-process cleanup pass")


def _is_transient_watch_batch_error(exc: Exception) -> bool:
    message = str(exc).lower()
    return _is_transient_watch_batch_message(message)


def _is_transient_watch_batch_message(message: str) -> bool:
    lowered = (message or "").lower()
    return any(
        marker in lowered
        for marker in (
            "typeerror: failed to fetch",
            "failed to fetch",
            "net::err_connection_closed",
            "net::err_connection_reset",
            "net::err_connection_timed_out",
            "net::err_tunnel_connection_failed",
            "net::err_proxy_connection_failed",
            "proxyerror",
            "read timeout",
            "timed out receiving message from renderer",
            "timed out",
        )
    )


def _is_immediate_direct_watch_batch_message(message: str) -> bool:
    lowered = (message or "").lower()
    return any(
        marker in lowered
        for marker in (
            "net::err_tunnel_connection_failed",
            "net::err_proxy_connection_failed",
        )
    )


def _is_no_data_only_watch_batch_message(message: str) -> bool:
    lowered = (message or "").lower()
    if "no product data" not in lowered:
        return False
    return not _is_transient_watch_batch_message(lowered)


def _is_transient_discord_delivery_error(exc: Exception) -> bool:
    retry_markers = (
        "cannot connect to host discord.com",
        "temporary failure in name resolution",
        "nodename nor servname provided",
        "name or service not known",
        "getaddrinfo failed",
        "server disconnected",
        "connection reset by peer",
        "network is unreachable",
        "timed out",
    )

    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, (socket.gaierror, TimeoutError, asyncio.TimeoutError, OSError, ConnectionError)):
            return True
        if isinstance(current, discord.DiscordServerError):
            return True
        if isinstance(current, aiohttp.ClientError):
            message = f"{type(current).__name__}: {current}".lower()
            if any(marker in message for marker in retry_markers):
                return True
        if isinstance(current, discord.HTTPException) and getattr(current, "status", None) in {429, 500, 502, 503, 504, 520, 522, 524}:
            return True
        message = f"{type(current).__name__}: {current}".lower()
        if any(marker in message for marker in retry_markers):
            return True
        current = current.__cause__ or current.__context__
    return False


async def _send_watchlist_dm(
    user_id: str,
    embed: discord.Embed,
    *,
    view: discord.ui.View | None = None,
    attempts: int | None = None,
) -> tuple[bool, Exception | None, bool]:
    last_exc: Exception | None = None
    max_attempts = max(1, attempts or WATCHLIST_DM_MAX_ATTEMPTS)
    for attempt in range(1, max_attempts + 1):
        try:
            discord_user = bot.get_user(int(user_id)) or await bot.fetch_user(int(user_id))
            async with user_dm_locks[user_id]:
                elapsed = time.time() - last_dm_time.get(user_id, 0)
                if elapsed < 2:
                    await asyncio.sleep(2 - elapsed)
                await discord_user.send(embed=embed, view=view)
                last_dm_time[user_id] = time.time()
            return True, None, False
        except Exception as exc:
            last_exc = exc
            transient = _is_transient_discord_delivery_error(exc)
            if not transient or attempt >= max_attempts:
                return False, last_exc, transient
            backoff = min(
                WATCHLIST_DM_RETRY_CAP_SECONDS,
                WATCHLIST_DM_RETRY_BASE_SECONDS * (2 ** (attempt - 1)),
            )
            backoff += random.uniform(0.0, min(1.0, backoff * 0.1))
            logging.warning(
                "Transient Discord DM failure for user=%s attempt %s/%s; retrying in %.1fs: %s",
                user_id,
                attempt,
                max_attempts,
                backoff,
                exc,
            )
            await asyncio.sleep(backoff)
    return False, last_exc, False

# Prepare bot
class BotWithHTTP(commands.Bot):
    async def close(self):
        try:
            try:
                await _scan_scheduler.stop()
            except Exception:
                logging.exception("Failed to stop scan scheduler cleanly during shutdown")
            await HTTP.aclose()
        finally:
            await super().close()

    async def on_command_error(self, ctx: commands.Context, error: commands.CommandError):
        if isinstance(error, commands.CommandNotFound):
            raw_content = getattr(ctx.message, "content", "").strip()
            command_name = raw_content.split()[0].lstrip("/").lower() if raw_content else ""
            redirect = LEGACY_TEXT_COMMAND_REDIRECTS.get(command_name)
            if redirect and not getattr(ctx.author, "bot", False):
                try:
                    await ctx.reply(
                        f"`/{command_name}` has been replaced. Use `{redirect}` instead.",
                        mention_author=False,
                    )
                except Exception:
                    logging.exception(
                        "Failed to send legacy-command redirect for %s from user=%s",
                        command_name,
                        getattr(ctx.author, "id", "unknown"),
                    )
            logging.info(
                "Ignoring unknown text command from %s (%s): %s",
                getattr(ctx.author, "name", "unknown"),
                getattr(ctx.author, "id", "unknown"),
                raw_content,
            )
            return
        await super().on_command_error(ctx, error)

intents = discord.Intents.default()
intents.messages = True
intents.guilds = True
intents.message_content = True
intents.members = True
bot = BotWithHTTP(command_prefix="/", intents=intents)

# In-memory usage trackers
usage_getdeals        = {}
usage_iteminfo_flags  = {}
iteminfo_last_command = {}
last_dm_time          = {}
user_dm_locks         = defaultdict(asyncio.Lock)
LEGACY_TEXT_COMMAND_REDIRECTS = {
    "hdlookup": "/iteminfo",
    "hdnation": "/post",
}


def _watch_batch_attempt_label(attempt_idx: int, total_attempts: int) -> tuple[int, int]:
    """
    Clamp attempt counters for logging when the retry plan is rewritten mid-loop
    (for example when skipping remaining proxies and forcing a direct pass).
    """
    total = max(1, int(total_attempts))
    current = min(max(1, int(attempt_idx)), total)
    return current, total


# Start background loops when the bot is ready.
@bot.event
async def on_ready():
    global _queue_processors_started, _queue_tasks

    # Load caches + ensure DB schema + restore persisted quotas
    try:
        _load_store_cache()
        ensure_db_schema()
        _load_usage_from_db()
    except Exception:
        logging.exception("Startup initialization failed")

    _write_metrics_snapshot()

    # Housekeeping loops
    if not cleanup_loop.is_running():
        cleanup_loop.start()
    if not metrics_heartbeat_loop.is_running():
        metrics_heartbeat_loop.start()
    if not monitor_watchlist.is_running():
        monitor_watchlist.start()
    # Off unless AUTO_DEALS_ENABLED: it is the only loop that generates gateway
    # load nobody asked for, so it does not switch itself on.
    if auto_deals.ENABLED and not auto_deals_loop.is_running():
        auto_deals_loop.start()
        logging.info(
            "auto_deals: sweep enabled -- %d store(s) per cycle, every %d min, "
            "leads at >=%d stores agreeing on >=%d%% off",
            auto_deals.STORES_PER_CYCLE, AUTO_DEALS_INTERVAL_MINS,
            auto_deals.MIN_STORES, auto_deals.MIN_PERCENT,
        )
    _update_watchlist_health("ready", supervision_enabled=True, last_error=None)
    await _scan_scheduler.start()

    # Clear in-flight getdeals users (queue persists across reconnects)
    active_getdeals.clear()

    # Sync slash commands
    try:
        await bot.tree.sync()
    except Exception:
        logging.exception("Slash command sync failed")

    # Start /getdeals queue processors (restart only crashed workers on reconnect)
    target_count = max(1, GETDEALS_QUEUE_WORKERS)
    if not _queue_processors_started:
        _queue_tasks = [
            bot.loop.create_task(queue_processor(), name=f"getdeals-queue-{i+1}")
            for i in range(target_count)
        ]
        _queue_processors_started = True
        logging.info("Queue processors started (%s workers).", len(_queue_tasks))
    else:
        restarted = 0
        for i, t in enumerate(_queue_tasks):
            if t.done():
                if t.exception():
                    logging.warning("Queue worker %s crashed: %s", t.get_name(), t.exception())
                _queue_tasks[i] = bot.loop.create_task(
                    queue_processor(), name=f"getdeals-queue-{i+1}"
                )
                restarted += 1
        if restarted:
            logging.info("Restarted %s crashed queue workers.", restarted)

    # NOTE: Admin API removed - now consolidated into flask_app.py
    # The duplicate Flask server was causing resource contention
    logging.info("✅ Bot ready as %s (%s)", bot.user, bot.user.id)


# ─── Wrapper for run_script_async with logging ──────────────────────────
_orig_run_script_async = utils_run_script_async

def _classify(stderr: str) -> str:
    lower = stderr.lower()
    if "traceback" in lower or "error" in lower:
        return "danger"
    if "warning" in lower:
        return "warning"
    return "normal"

async def run_script_async(
    cmd,
    timeout: int | None = None,
    *,
    priority: str = "interactive",
    user_id: str = "system",
    cwd: str | None = None,
    cleanup_paths: list[str] | None = None,
    requested_browsers: int | None = None,
):
    _maybe_reap_orphan_scan_processes()
    if requested_browsers is None:
        requested_browsers = command_requested_browsers(cmd) if "--browser" in cmd else 0
    strict_scan_all = "--scan-all" in cmd
    if strict_scan_all and requested_browsers < 2 and "--browser" in cmd:
        requested_browsers = 2
    effective_cmd = list(cmd)
    if "--browser" in effective_cmd and requested_browsers > 1:
        effective_cmd = with_multi_browser(effective_cmd, requested_browsers)
    result = {}
    returncode = None
    telemetry = "n/a"
    try:
        result = await asyncio.wait_for(
            _scan_scheduler.submit(
                cmd=effective_cmd,
                timeout=timeout or SUBPROC_TIMEOUT_SECS,
                priority=priority,
                user_id=str(user_id or "system"),
                cwd=cwd,
                cleanup_paths=cleanup_paths,
                requested_browsers=requested_browsers,
                allow_partial_browsers=not strict_scan_all,
            ),
            (timeout or SUBPROC_TIMEOUT_SECS) + 20,
        )
        stdout = (result.get("stdout") or "").strip()
        stderr = (result.get("stderr") or "").strip()
        returncode = result.get("returncode")
        telemetry = (
            f"pid={result.get('pid')} rc={returncode} "
            f"dur={round(float(result.get('duration_secs') or 0.0), 2)}s "
            f"exit={result.get('exit_reason')} slots={result.get('allocated_browser_slots', 0)}"
        )
        if result.get("timed_out"):
            stderr = (stderr + "\n" if stderr else "") + f"Timeout after {timeout or SUBPROC_TIMEOUT_SECS}s"
    except asyncio.TimeoutError:
        classification = "danger"
        msg = f"Command timed out after {timeout or SUBPROC_TIMEOUT_SECS}s: {' '.join(effective_cmd)}"
        path = log_event(classification, msg)
        logging.error(f"Script timeout for {' '.join(effective_cmd)} -> {path}")
        return "", f"Timeout after {timeout or SUBPROC_TIMEOUT_SECS}s"
    except TimeoutError as exc:
        classification = "warning"
        msg = f"Scheduler wait timed out for command: {' '.join(effective_cmd)}\n{exc}"
        path = log_event(classification, msg)
        logging.warning(f"Scheduler capacity wait timed out for {' '.join(effective_cmd)} -> {path}")
        return "", str(exc)
    except RuntimeError as exc:
        classification = "warning"
        msg = f"Command rejected by scheduler: {' '.join(effective_cmd)}\nReason: {exc}"
        path = log_event(classification, msg)
        logging.warning(f"Scheduler rejected command {' '.join(effective_cmd)} -> {path}")
        return "", str(exc)
    except Exception as exc:
        # Fallback path if scheduler is unavailable for any reason.
        stdout, stderr = await _orig_run_script_async(
            effective_cmd,
            timeout=timeout or SUBPROC_TIMEOUT_SECS,
            cwd=cwd,
            cleanup_paths=cleanup_paths,
        )
        if stderr:
            stderr = f"{stderr}\n[Scheduler fallback after error: {exc}]"

    # Browser scripts sometimes emit fallback diagnostics on stderr even when they
    # recover, exit 0, and write a valid output file. Treat rc/timed_out as the
    # authoritative failure signal here and let downstream callers decide whether
    # missing output is a real scan failure.
    has_real_error = bool(result.get("timed_out")) or (returncode not in (None, 0))
    classification = "warning" if has_real_error else "normal"
    msg = f"Command: {' '.join(effective_cmd)}\nTelemetry: {telemetry}\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}"
    path = log_event(classification, msg)
    if has_real_error:
        logging.error(f"Script error for {' '.join(effective_cmd)} -> {path}")
    else:
        logging.info(f"Script executed: {' '.join(effective_cmd)} -> {path}")
    return stdout, stderr

# ─── Logging Setup ─────────────────────────────────────────────────────
# Absolute. Path("logs") is relative to the process CWD, so under systemd (or
# any launcher with its own WorkingDirectory) this wrote event logs into some
# unrelated directory -- or, when that directory is not writable, raised
# OSError at import time and took the bot down before it started.
LOG_DIR = Path(BASE_DIR) / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

# Size-bounded and idempotent: main.py imports this module, so a plain
# basicConfig here would either be ignored or duplicate every record.
from logging_setup import configure_logging, prune_log_archive

configure_logging(fmt="%(asctime)s [%(levelname)s] %(message)s")

def _compress_write(path: Path, content: str) -> None:
    with gzip.open(path, "wt", encoding="utf-8") as f:
        f.write(content)

_log_events_since_prune = 0
LOG_PRUNE_EVERY = max(1, int(os.getenv("LOG_ARCHIVE_PRUNE_EVERY", "200")))


def log_event(classification: str, message: str) -> Path:
    """Write a message to a new compressed log file and return its path."""
    global _log_events_since_prune
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    uid = uuid.uuid4().hex
    fname = f"{ts}_{uid}.log.gz"
    log_path = LOG_DIR / fname
    _compress_write(log_path, f"[{classification.upper()}] {message}\n")

    # Nothing used to remove these; the reference deployment reached 6,773 files.
    # Amortised so we stat the directory once every LOG_PRUNE_EVERY writes.
    _log_events_since_prune += 1
    if _log_events_since_prune >= LOG_PRUNE_EVERY:
        _log_events_since_prune = 0
        try:
            prune_log_archive(LOG_DIR)
        except Exception:
            logging.getLogger(__name__).debug("log archive prune failed", exc_info=True)

    return log_path

def _iter_managed_logs():
    """
    Yield real gzipped bot logs and opportunistically remove macOS AppleDouble
    sidecar files that can appear as `._*.log.gz`.
    """
    for p in LOG_DIR.glob("*.log.gz"):
        if p.name.startswith("._"):
            try:
                p.unlink()
            except Exception:
                pass
            continue
        yield p

def cleanup_logs():
    cutoff = time.time() - 3 * 24 * 60 * 60
    for p in _iter_managed_logs():
        try:
            if p.stat().st_mtime < cutoff:
                p.unlink()
        except Exception:
            pass
    runtime_tmp_root = os.path.join(BASE_DIR, os.getenv("RUNTIME_TEMP_SUBDIR", ".runtime_tmp"))
    # Opportunistic cleanup of stale runtime artifacts from interrupted scans.
    cleanup_runtime_artifacts(
        [
            os.path.join(BASE_DIR, "store_search_output_*"),
            os.path.join(BASE_DIR, "clearance_items_*.jsonl"),
            os.path.join(BASE_DIR, "*.signals.*.jsonl"),
            os.path.join(BASE_DIR, "*.stockcheck.*.jsonl"),
            os.path.join(BASE_DIR, "all_products_*.json"),
            os.path.join(runtime_tmp_root, "iteminfo", "store_search_output_*.json"),
            os.path.join(runtime_tmp_root, "iteminfo", "clearance_items_*.jsonl"),
            os.path.join(runtime_tmp_root, "web_iteminfo", "store_search_output_*.json"),
            os.path.join(runtime_tmp_root, "web_iteminfo", "clearance_items_*.jsonl"),
        ]
    )


def _stderr_has_proxy_bootstrap_error(stderr_text: str) -> bool:
    if not stderr_text:
        return False
    lower = stderr_text.lower()
    markers = (
        "no usable proxies",
        "nodriver not available",
        "install nodriver",
        "proxy-only requested",
        "only authenticated proxies present",
    )
    return any(m in lower for m in markers)


def _summarize_stderr_line(stderr_text: str) -> str:
    if not stderr_text:
        return "Unknown scanner error."
    lines = [ln.strip() for ln in stderr_text.splitlines() if ln.strip()]
    if not lines:
        return "Unknown scanner error."
    preferred = []
    for ln in lines:
        l = ln.lower()
        if "[error]" in l or " error " in f" {l} " or "no usable proxies" in l or "nodriver" in l:
            preferred.append(ln)
    return (preferred[0] if preferred else lines[-1])[:350]


def _normalize_image_url(url: str | None) -> str | None:
    raw = (url or "").strip()
    if not raw:
        return None
    lowered = raw.lower()
    if lowered in {"none", "null", "n/a", "na"}:
        return None
    raw = re.sub(r"<\s*size\s*>", "300", raw, flags=re.IGNORECASE)
    raw = raw.replace("%3CSIZE%3E", "300").replace("%3csize%3e", "300")
    if raw.startswith("//"):
        raw = f"https:{raw}"
    elif raw.startswith("/"):
        raw = f"https://www.homedepot.com{raw}"
    elif not raw.startswith(("http://", "https://")) and "images.thdstatic.com" in raw:
        raw = f"https://{raw.lstrip('/')}"
    parsed = urllib.parse.urlparse(raw)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return None
    return raw


def _getdeals_weekly_limit_for_tier(tier: str) -> int:
    if runtime_infinite_scans_enabled():
        return -1
    if tier in ("admin", "unlimited"):
        return -1
    if tier == "national":
        return National_GETDEALS_WEEKLY_LIMIT
    if tier == "state":
        return state_GETDEALS_WEEKLY_LIMIT
    if tier == "basic":
        return Basic_GETDEALS_WEEKLY_LIMIT
    return 0


def _current_getdeals_usage(user_id: str) -> dict:
    current_week = get_current_week_start()
    entry = usage_getdeals.get(user_id)
    if not entry or entry.get("week_start") != current_week:
        entry = {"week_start": current_week, "count": 0}
        usage_getdeals[user_id] = entry
    return entry


def _increment_getdeals_usage(user_id: str) -> None:
    entry = _current_getdeals_usage(user_id)
    entry["count"] = int(entry.get("count", 0)) + 1
    usage_getdeals[user_id] = entry
    _save_usage_getdeals(user_id)


def _getdeals_failure_message(stderr_text: str = "", *, timed_out: bool = False) -> str:
    lower = (stderr_text or "").lower()
    if timed_out:
        return "Scan timed out while waiting for scanner capacity. Please retry shortly."
    if (
        "timed out waiting for browser slots" in lower
        or "per-user scan queue limit reached" in lower
        or "queue limit reached" in lower
        or "capacity" in lower and "timeout" in lower
    ):
        return "Scanner capacity is saturated right now. Please retry in a minute."
    if _stderr_has_proxy_bootstrap_error(stderr_text):
        return "Proxy bootstrap failed for this scan. Please retry in a few minutes."
    if "proxy" in lower and any(k in lower for k in ("timeout", "refused", "407", "auth", "connect")):
        return "Proxy connection failed while scanning. Please retry in a few minutes."
    return "Something went wrong. Try again later."


def _strip_known_benign_stderr_noise(stderr_text: str) -> str:
    """
    Remove known benign asyncio transport teardown noise emitted by some
    browser stacks when subprocess event loops close during shutdown.
    """
    if not stderr_text:
        return stderr_text

    # Drop repeated asyncio transport destructor tracebacks:
    # "Exception ignored in: <function BaseSubprocessTransport.__del__ ...>"
    transport_tb = re.compile(
        r"Exception ignored in: <function BaseSubprocessTransport\.__del__ at 0x[0-9a-fA-F]+>\n"
        r"Traceback \(most recent call last\):\n"
        r"(?:  File .+\n)+"
        r"RuntimeError: Event loop is closed\n?",
        re.MULTILINE,
    )
    cleaned = re.sub(transport_tb, "", stderr_text)

    # Drop nodriver loop-close warnings for already-terminated pids.
    cleaned_lines = []
    for ln in cleaned.splitlines():
        if "that handles pid" in ln and "is closed" in ln and "Loop <_UnixSelectorEventLoop" in ln:
            continue
        cleaned_lines.append(ln)

    return "\n".join(cleaned_lines).strip()

# Run cleanup once a day
@tasks.loop(hours=24)
async def cleanup_loop():
    cleanup_logs()

@cleanup_loop.before_loop
async def before_cleanup():
    await bot.wait_until_ready()




def ensure_started(func):
    """
    Check whether the invoking user has run /start before (i.e. has a row
    in user_settings). If not, send an ephemeral message and return early.
    """
    @wraps(func)
    async def wrapper(interaction: discord.Interaction, *args, **kwargs):
        user_id = str(interaction.user.id)
        conn = get_db()
        try:
            cur  = conn.cursor()
            cur.execute("SELECT 1 FROM user_settings WHERE user_id = ?", (user_id,))
            if cur.fetchone() is None:
                await safe_followup_send(
                    interaction,
                    content="❌ You must run `/start` first and set a default ZIP before using any other commands.",
                    ephemeral=True
                )
                return
        finally:
            conn.close()
        return await func(interaction, *args, **kwargs)
    return wrapper


# ─── Runtime config (ENV-driven) ─────────────────────────────────────────────
SCAN_WORKERS           = int(os.getenv("SCAN_WORKERS", "3"))
MAX_WATCH              = int(os.getenv("MAX_WATCH", "350"))
JSONL_WAIT_SECS        = int(os.getenv("JSONL_WAIT_SECS", "700"))
SUBPROC_TIMEOUT_SECS   = int(os.getenv("SUBPROC_TIMEOUT_SECS", "600"))
GETDEALS_STOCKCHECK_TIMEOUT_SECS = max(
    SUBPROC_TIMEOUT_SECS,
    int(os.getenv("GETDEALS_STOCKCHECK_TIMEOUT_SECS", "3600")),
)
GETDEALS_PRODUCTS_TIMEOUT_SECS = max(
    SUBPROC_TIMEOUT_SECS,
    int(os.getenv("GETDEALS_PRODUCTS_TIMEOUT_SECS", "900")),
)
ITEMINFO_STATE_TIMEOUT_SECS = max(
    SUBPROC_TIMEOUT_SECS,
    int(os.getenv("ITEMINFO_STATE_TIMEOUT_SECS", "900")),
)
ITEMINFO_SCANALL_TIMEOUT_SECS = max(
    ITEMINFO_STATE_TIMEOUT_SECS,
    int(os.getenv("ITEMINFO_SCANALL_TIMEOUT_SECS", "1500")),
)
ITEMINFO_STATE_TIMEOUT_PER_STORE_SECS = max(
    1.0,
    float(os.getenv("ITEMINFO_STATE_TIMEOUT_PER_STORE_SECS", "15")),
)
ITEMINFO_STATE_TIMEOUT_MAX_SECS = max(
    ITEMINFO_STATE_TIMEOUT_SECS,
    int(os.getenv("ITEMINFO_STATE_TIMEOUT_MAX_SECS", str(max(1800, ITEMINFO_SCANALL_TIMEOUT_SECS)))),
)
POST_SCANALL_TIMEOUT_SECS = max(
    ITEMINFO_SCANALL_TIMEOUT_SECS,
    int(os.getenv("POST_SCANALL_TIMEOUT_SECS", str(ITEMINFO_SCANALL_TIMEOUT_SECS))),
)
# Absolute. A bare relative name resolves only while the process CWD is the repo
# root, which is not true under systemd or any launcher with its own
# WorkingDirectory -- and the failure is a silent empty store cache, not an
# error. script_path() leaves an absolute override alone.
STORES_JSON_PATH       = script_path(os.getenv("STORES_JSON_PATH", "stores_by_state.json"))
METRICS_LOG_PATH       = str(Path(os.getenv("METRICS_LOG_PATH", str(Path(BASE_DIR) / "metrics.log"))).expanduser())
METRICS_FLUSH_INTERVAL_SECS = max(5.0, float(os.getenv("METRICS_FLUSH_INTERVAL_SECS", "60")))
METRICS_HEARTBEAT_INTERVAL_SECS = max(
    METRICS_FLUSH_INTERVAL_SECS,
    float(os.getenv("METRICS_HEARTBEAT_INTERVAL_SECS", str(int(METRICS_FLUSH_INTERVAL_SECS)))),
)
DEFAULT_INTERACTIVE_MULTI_BROWSER = int(os.getenv("DEFAULT_INTERACTIVE_MULTI_BROWSER", "4"))
DEFAULT_BACKGROUND_MULTI_BROWSER = int(os.getenv("DEFAULT_BACKGROUND_MULTI_BROWSER", "2"))
# /getdeals is API-first by default. Browser counts only apply when
# GETDEALS_FORCE_BROWSER=1 preserves the legacy browser transport.
# stockcheck exits with this when every first-page request was rejected, which
# is different from "this store has no clearance items". See stockcheck.EXIT_ALL_BLOCKED.
STOCKCHECK_EXIT_ALL_BLOCKED = 3
# Scan from the host address instead of the proxy pool. Worth setting wherever
# the host's own IP is the one the gateway still answers -- a dedicated scanning
# box, say -- because a stale pool is slower than no pool at all.
#
# It covers BOTH phases on purpose. Applying it only to the scan left enrichment
# still dialling the stale pool: the scan finished in three minutes with 1,011
# clearance signals and the enrichment then resolved 0 of them, so the user got
# a link to an empty sheet from a store that plainly had stock. Measured on the
# same 40 items -- through the pool 0/40, direct 40/40.
GETDEALS_STOCKCHECK_NO_PROXY = os.getenv("GETDEALS_STOCKCHECK_NO_PROXY", "0").strip().lower() in {"1", "true", "yes", "on"}

GETDEALS_STOCKCHECK_DESIRED_BROWSERS = max(1, int(os.getenv("GETDEALS_STOCKCHECK_DESIRED_BROWSERS", "8")))
GETDEALS_PRODUCTS_DESIRED_BROWSERS = max(1, int(os.getenv("GETDEALS_PRODUCTS_DESIRED_BROWSERS", "8")))
GETDEALS_STOCKCHECK_CONCURRENCY = max(1, int(os.getenv("GETDEALS_STOCKCHECK_CONCURRENCY", "160")))
GETDEALS_STOCKCHECK_PER_PROXY_RPS = max(0.0, float(os.getenv("GETDEALS_STOCKCHECK_PER_PROXY_RPS", "6")))
GETDEALS_STOCKCHECK_ROUTE_CONCURRENCY = max(1, int(os.getenv("GETDEALS_STOCKCHECK_ROUTE_CONCURRENCY", "1")))
GETDEALS_STOCKCHECK_DIRECT_CONCURRENCY = max(1, int(os.getenv("GETDEALS_STOCKCHECK_DIRECT_CONCURRENCY", "40")))
GETDEALS_STOCKCHECK_MAX_PROXIES = max(1, int(os.getenv("GETDEALS_STOCKCHECK_MAX_PROXIES", "1000")))
# 206 handling. These used to default to threshold=1 / cooldown=30, which
# overrode stockcheck's own 6 / 240 and defeated the mechanism it documents as
# "cooldown first; only disable after N consecutive hits".
#
# With threshold=1 the first 206 on a route calls pool.disable(), which is
# terminal for the process -- there is no re-enable path -- so the soft-block
# branch (escalating backoff + cooldown) was unreachable during /getdeals. Any
# systemic cause of 206s therefore destroyed the whole pool in a single pass
# rather than cooling routes and retrying. The 206s turned out to be a
# UA-vs-TLS fingerprint mismatch affecting every request equally, so that is
# exactly what happened.
#
# Defaults now match stockcheck's designed intent. Still env-overridable.
GETDEALS_STOCKCHECK_206_DISABLE_THRESHOLD = max(1, int(os.getenv("GETDEALS_STOCKCHECK_206_DISABLE_THRESHOLD", "6")))
GETDEALS_STOCKCHECK_206_COOLDOWN = max(1, int(os.getenv("GETDEALS_STOCKCHECK_206_COOLDOWN", "240")))
# Validation ON by default. It costs one tiny probe per proxy, run in parallel
# (a whole pool clears in about a second), and it is the single most effective
# thing available when the pool is low quality: measured against this gateway, 9
# of 10 cheap datacenter proxies fail every request. Skipping validation does
# not avoid that cost, it just pays it one real request at a time, mid-scan,
# with a cooldown attached to each discovery.
GETDEALS_STOCKCHECK_SKIP_PROXY_VALIDATE = (
    os.getenv("GETDEALS_STOCKCHECK_SKIP_PROXY_VALIDATE", "0").strip().lower()
    in {"1", "true", "yes", "on"}
)
GETDEALS_STOCKCHECK_NO_JITTER = (
    os.getenv("GETDEALS_STOCKCHECK_NO_JITTER", "1").strip().lower()
    in {"1", "true", "yes", "on"}
)
# Finished results are cached until the next clearance drop rather than for a
# flat span. Clearance is replaced in a drop instead of decaying, so a fixed TTL
# is right or badly wrong purely by time of day: a 22:00 scan cached for 8 hours
# serves PRE-drop stock until 06:00, through the most valuable hours. See
# result_cache for the boundary rule and the timezone choice.
_deals_cache = result_cache.DealsCache(
    os.path.join(BASE_DIR or os.path.dirname(os.path.abspath(__file__)), ".deals_cache")
)

# Which transport is currently working. Both phases are API-first with a browser
# fallback, which is right while the API works and pure overhead while it does
# not. Rather than hard-coding either order, remember what happened last time
# and re-probe periodically. See transport_health.
_transport_health = transport_health.TransportHealth(
    os.path.join(BASE_DIR or os.path.dirname(os.path.abspath(__file__)), ".transport_health.json")
)

# Cross-store clearance observations. Every scan feeds this, whether a user
# asked for it or the sweep scheduled it -- a scan a user paid for is exactly
# as good as evidence, so the feature strengthens as the bot gets used.
_lead_store = auto_deals.LeadStore(
    os.path.join(BASE_DIR or os.path.dirname(os.path.abspath(__file__)), ".auto_deals")
)

# Capped well below a typical file-descriptor ceiling. Measured on a host with
# `ulimit -n` = 256, the previous 400/1000 defaults exhausted descriptors before
# the gateway had a say -- every item failed with "Too many open files". The
# gateway refuses sustained API volume regardless of tuning, so the old numbers
# bought nothing but load on the machine and a faster path to being blocked.
GETDEALS_PRODUCTS_MAX_WORKERS = max(1, int(os.getenv("GETDEALS_PRODUCTS_MAX_WORKERS", "24")))
GETDEALS_PRODUCTS_MAX_CONNECTIONS = max(1, int(os.getenv("GETDEALS_PRODUCTS_MAX_CONNECTIONS", "48")))
GETDEALS_PRODUCTS_MPI_CHUNK = max(5, int(os.getenv("GETDEALS_PRODUCTS_MPI_CHUNK", "50")))

# Updated to use itemsearchworking.py which has the current/working flags
# Flag reference:
#   --item (or --itemid, --itemId) = item ID to search
#   --storeid (or --storeId) = single store ID
#   --state = state code (lowercase, e.g., 'ny')
#   --scan-all = scan all stores
#   --user-id = user ID for output file naming
ITEMSEARCH_SCRIPT      = script_path(os.getenv("ITEMSEARCH_SCRIPT", "itemsearchworking.py"))

# ─── Scan-All Feature Toggle ─────────────────────────────────────────────────
# Controlled via admin_settings DB table (key: scanall_enabled).
# This env var sets the default if no DB row exists yet.
# Shared with flask_app via config so the two processes cannot disagree.
SCANALL_ENABLED = SCANALL_ENABLED_DEFAULT

# Watchlist monitoring timing/robustness
# monitor_watchlist loop runs every 10 minutes; we add jitter to spread load so it's ~10–15 minutes.
WATCH_POLL_JITTER_SECS = int(os.getenv("WATCH_POLL_JITTER_SECS", "300"))  # +0..300s
# Store-level scans should be fast; keep this shorter than JSONL_WAIT_SECS (which is used for big scans)
WATCH_JSONL_WAIT_SECS  = int(os.getenv("WATCH_JSONL_WAIT_SECS", "60"))
WATCH_BATCH_HEADLESS = os.getenv("WATCH_BATCH_HEADLESS", "0").strip().lower() in ("1", "true", "yes")
WATCH_MONITOR_DESIRED_BROWSERS = max(1, int(os.getenv("WATCH_MONITOR_DESIRED_BROWSERS", "1")))
WATCH_FALLBACK_CONCURRENCY = max(1, int(os.getenv("WATCH_FALLBACK_CONCURRENCY", "6")))
# A browser retry costs about 675MB per session, so it runs narrower than the
# API pass. Six concurrent browsers is ~4GB for a background task.
WATCH_BROWSER_CONCURRENCY = max(1, int(os.getenv("WATCH_BROWSER_CONCURRENCY", "2")))
WATCH_BATCH_BROWSER_SLOTS = 1
WATCH_BATCH_PROXY_ATTEMPTS = max(1, int(os.getenv("WATCH_BATCH_PROXY_ATTEMPTS", "4")))
WATCH_BATCH_TRY_DIRECT_AFTER_PROXY_FAILURE = os.getenv(
    "WATCH_BATCH_TRY_DIRECT_AFTER_PROXY_FAILURE",
    "1",
).strip().lower() in ("1", "true", "yes")
WATCH_BATCH_MAX_CONSECUTIVE_NO_DATA_PROXY_FAILURES_BEFORE_DIRECT = max(
    1,
    # Recent production logs show that once a proxy yields an all-items
    # "No product data" batch, the next proxy attempt often does the same
    # before direct mode succeeds. Default to bailing out after the first
    # such proxy failure so degraded ticks recover faster.
    int(os.getenv("WATCH_BATCH_MAX_CONSECUTIVE_NO_DATA_PROXY_FAILURES_BEFORE_DIRECT", "1")),
)
WATCH_BATCH_MAX_CONSECUTIVE_TRANSIENT_PROXY_FAILURES_BEFORE_DIRECT = max(
    1,
    # Production ticks can hit several back-to-back tunnel/connectivity
    # failures where each proxy fails the entire batch and direct mode then
    # succeeds immediately. Bail out after the first such proxy failure so the
    # watchlist monitor recovers faster under bad proxy pool conditions.
    int(os.getenv("WATCH_BATCH_MAX_CONSECUTIVE_TRANSIENT_PROXY_FAILURES_BEFORE_DIRECT", "1")),
)
WATCH_BATCH_DIRECT_MODE_BACKOFF_SECS = max(
    60,
    int(os.getenv("WATCH_BATCH_DIRECT_MODE_BACKOFF_SECS", "1800")),
)
WATCH_PROXY_COOLDOWN_SECS = max(60, int(os.getenv("WATCH_PROXY_COOLDOWN_SECS", "3600")))
WATCH_PROXY_FAILURE_STREAK_WINDOW_SECS = max(
    WATCH_PROXY_COOLDOWN_SECS,
    int(os.getenv("WATCH_PROXY_FAILURE_STREAK_WINDOW_SECS", "21600")),
)
WATCH_PROXY_REPEAT_FAILURE_BACKOFF_SECS = max(
    WATCH_PROXY_COOLDOWN_SECS,
    int(os.getenv("WATCH_PROXY_REPEAT_FAILURE_BACKOFF_SECS", "21600")),
)
WATCH_PROXY_NO_DATA_QUARANTINE_THRESHOLD = max(
    2,
    int(os.getenv("WATCH_PROXY_NO_DATA_QUARANTINE_THRESHOLD", "3")),
)
WATCH_PROXY_NO_DATA_COOLDOWN_SECS = max(
    60,
    int(os.getenv("WATCH_PROXY_NO_DATA_COOLDOWN_SECS", "1800")),
)
WATCH_PROXY_NO_DATA_REPEAT_BACKOFF_SECS = max(
    WATCH_PROXY_NO_DATA_COOLDOWN_SECS,
    int(os.getenv("WATCH_PROXY_NO_DATA_REPEAT_BACKOFF_SECS", "7200")),
)
WATCH_PROXY_NO_DATA_QUARANTINE_SECS = max(
    WATCH_PROXY_NO_DATA_REPEAT_BACKOFF_SECS,
    int(os.getenv("WATCH_PROXY_NO_DATA_QUARANTINE_SECS", str(WATCH_PROXY_NO_DATA_REPEAT_BACKOFF_SECS))),
)
WATCH_PROXY_HISTORY_RETENTION_SECS = max(
    WATCH_PROXY_NO_DATA_QUARANTINE_SECS,
    int(os.getenv("WATCH_PROXY_HISTORY_RETENTION_SECS", str(7 * 86400))),
)
WATCH_PROXY_STATE_PATH = Path(BASE_DIR) / "watch_proxy_state.json"
WATCH_DIRECT_PREFERENCE_KEY = "__direct_preference__"


@tasks.loop(seconds=METRICS_HEARTBEAT_INTERVAL_SECS)
async def metrics_heartbeat_loop():
    _write_metrics_snapshot()


@metrics_heartbeat_loop.before_loop
async def before_metrics_heartbeat():
    await bot.wait_until_ready()


def _interactive_iteminfo_timeout_secs(*, scanall: bool, state: str | None) -> int:
    if scanall:
        return ITEMINFO_SCANALL_TIMEOUT_SECS
    if state:
        store_count = _state_store_count(state)
        if store_count <= 0:
            return ITEMINFO_STATE_TIMEOUT_SECS
        scaled_timeout = int((store_count * ITEMINFO_STATE_TIMEOUT_PER_STORE_SECS) + 0.999)
        return min(
            ITEMINFO_STATE_TIMEOUT_MAX_SECS,
            max(ITEMINFO_STATE_TIMEOUT_SECS, scaled_timeout),
        )
    return SUBPROC_TIMEOUT_SECS


def _state_store_count(state: str | None) -> int:
    if not state:
        return 0
    if not STORES_BY_STATE:
        _load_store_cache()
    key = str(state).strip()
    for candidate in (key, key.upper(), key.lower()):
        stores = STORES_BY_STATE.get(candidate)
        if isinstance(stores, list):
            return len(stores)
    return 0


def _resolve_interactive_browser_request(desired_browsers: int) -> tuple[int, dict]:
    """
    Pick a launch size that the scheduler can actually satisfy right now.

    Browser-forced interactive scans used to hard-require their configured slot
    count. When the controller had scaled the global ceiling below that count,
    the request could sit until timeout even with no active scans. We instead
    use the current ceiling/availability as the launch target and log when we
    had to shrink it.
    """
    desired = max(1, int(desired_browsers or 1))
    limits = _capacity_manager.get_limits()
    allowed = max(0, int(limits.get("global_allowed", desired) or 0))
    active = max(0, int(limits.get("global_active", 0) or 0))
    available = max(0, int(limits.get("global_available", max(0, allowed - active)) or 0))

    if active == 0:
        ceiling = allowed
    else:
        ceiling = available

    effective = max(1, min(desired, ceiling or 1))
    return effective, limits


def _normalize_proxy_line(raw: str) -> str | None:
    s = (raw or "").strip()
    if not s or s.startswith("#"):
        return None
    if "://" in s:
        return s
    parts = s.split(":")
    if len(parts) == 4:
        host, port, user, password = parts
        return f"http://{user}:{password}@{host}:{port}"
    if len(parts) == 2:
        host, port = parts
        return f"http://{host}:{port}"
    return f"http://{s}"


def _describe_proxy(proxy: str | None) -> str:
    if not proxy:
        return "direct"
    trimmed = proxy.strip()
    if "@" in trimmed:
        trimmed = trimmed.rsplit("@", 1)[-1]
    return trimmed.replace("http://", "").replace("https://", "")


def _summarize_watch_batch_errors(batch_results: list[dict], limit: int = 3) -> str:
    counts: dict[str, int] = {}
    for result in batch_results:
        err = str(result.get("error") or "unknown").strip() or "unknown"
        counts[err] = counts.get(err, 0) + 1
    if not counts:
        return "no error details returned"
    top = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:max(1, limit)]
    return ", ".join(f"{count}x {err[:120]}" for err, count in top)


def _load_watch_proxy_state() -> dict[str, dict]:
    try:
        if not WATCH_PROXY_STATE_PATH.exists():
            return {}
        raw = json.loads(WATCH_PROXY_STATE_PATH.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            now = time.time()
            normalized: dict[str, dict] = {}
            changed = False
            for proxy, meta in raw.items():
                if not proxy or not isinstance(meta, dict):
                    changed = True
                    continue
                normalized_meta = dict(meta)
                updated_at = float(normalized_meta.get("updated_at") or 0)
                until_ts = float(normalized_meta.get("until_ts") or 0)
                no_data_failures = max(0, int(normalized_meta.get("no_data_failure_count") or 0))
                lifetime_failure_count = max(
                    0,
                    int(normalized_meta.get("lifetime_failure_count") or normalized_meta.get("failure_count") or 0),
                )
                lifetime_no_data_failure_count = max(
                    0,
                    int(
                        normalized_meta.get("lifetime_no_data_failure_count")
                        or normalized_meta.get("no_data_failure_count")
                        or 0
                    ),
                )
                normalized_meta["lifetime_failure_count"] = max(
                    lifetime_failure_count,
                    max(0, int(normalized_meta.get("failure_count") or 0)),
                )
                normalized_meta["lifetime_no_data_failure_count"] = max(
                    lifetime_no_data_failure_count,
                    no_data_failures,
                )
                if updated_at and (now - updated_at) > WATCH_PROXY_FAILURE_STREAK_WINDOW_SECS:
                    if (
                        int(normalized_meta.get("failure_count") or 0) != 0
                        or no_data_failures != 0
                    ):
                        normalized_meta["failure_count"] = 0
                        normalized_meta["no_data_failure_count"] = 0
                        changed = True
                reason = str(normalized_meta.get("reason") or "")
                if _is_no_data_only_watch_batch_message(reason):
                    max_until_ts = now + WATCH_PROXY_NO_DATA_REPEAT_BACKOFF_SECS
                    if until_ts > max_until_ts:
                        normalized_meta["until_ts"] = max_until_ts
                        changed = True
                normalized[proxy] = normalized_meta
            if changed:
                _save_watch_proxy_state(normalized)
            return normalized
    except Exception:
        logging.exception("monitor_watchlist: failed reading proxy state at %s", WATCH_PROXY_STATE_PATH)
    return {}


def _save_watch_proxy_state(state: dict[str, dict]) -> None:
    tmp_path = WATCH_PROXY_STATE_PATH.with_name(
        f".{WATCH_PROXY_STATE_PATH.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    )
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(json.dumps(state, indent=2, sort_keys=True))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, WATCH_PROXY_STATE_PATH)
    except Exception:
        logging.exception("monitor_watchlist: failed writing proxy state at %s", WATCH_PROXY_STATE_PATH)
        try:
            tmp_path.unlink(missing_ok=True)
        except Exception:
            pass


def _prune_watch_proxy_state(state: dict[str, dict], now: float | None = None) -> dict[str, dict]:
    now_ts = now or time.time()
    pruned: dict[str, dict] = {}
    for proxy, meta in (state or {}).items():
        if not proxy or not isinstance(meta, dict):
            continue
        updated_at = float(meta.get("updated_at") or 0)
        until_ts = float(meta.get("until_ts") or 0)
        if until_ts > now_ts or (updated_at and (now_ts - updated_at) <= WATCH_PROXY_HISTORY_RETENTION_SECS):
            pruned[proxy] = meta
    return pruned


def _proxy_health_sort_key(proxy: str, state: dict[str, dict]) -> tuple[int, int, float]:
    meta = state.get(proxy) or {}
    return (
        int(meta.get("failure_count") or 0),
        int(meta.get("no_data_failure_count") or 0),
        int(meta.get("lifetime_no_data_failure_count") or 0),
        int(meta.get("lifetime_failure_count") or 0),
        float(meta.get("updated_at") or 0),
    )


def _get_watch_direct_preference(now: float | None = None) -> dict[str, object] | None:
    state = _load_watch_proxy_state()
    meta = state.get(WATCH_DIRECT_PREFERENCE_KEY)
    if not isinstance(meta, dict):
        return None
    now_ts = now or time.time()
    until_ts = float(meta.get("until_ts") or 0)
    if until_ts <= now_ts:
        state.pop(WATCH_DIRECT_PREFERENCE_KEY, None)
        _save_watch_proxy_state(state)
        return None
    return meta


def _set_watch_direct_preference(reason: str, cooldown_secs: int | None = None) -> None:
    now = time.time()
    applied_cooldown_secs = max(60, int(cooldown_secs or WATCH_BATCH_DIRECT_MODE_BACKOFF_SECS))
    state = _load_watch_proxy_state()
    until_ts = now + applied_cooldown_secs
    state[WATCH_DIRECT_PREFERENCE_KEY] = {
        "until_ts": until_ts,
        "updated_at": now,
        "reason": (reason or "recent proxy batch failures")[:240],
    }
    _save_watch_proxy_state(state)
    logging.warning(
        "⚠️ monitor_watchlist: preferring direct mode for %ss after recent full-batch proxy failure(s) (%s)",
        int(until_ts - now),
        (reason or "recent proxy batch failures")[:160],
    )


def _clear_watch_direct_preference() -> None:
    state = _load_watch_proxy_state()
    if WATCH_DIRECT_PREFERENCE_KEY not in state:
        return
    state.pop(WATCH_DIRECT_PREFERENCE_KEY, None)
    _save_watch_proxy_state(state)
    logging.info("⏱️ monitor_watchlist: cleared temporary direct-mode preference after proxy recovery")


def _mark_watch_proxy_unhealthy(proxy: str | None, reason: str, cooldown_secs: int | None = None) -> None:
    if not proxy:
        return
    now = time.time()
    state = _load_watch_proxy_state()
    prev_meta = state.get(proxy) or {}
    normalized_reason = (reason or "unknown").strip() or "unknown"
    prev_updated_at = float(prev_meta.get("updated_at") or 0)
    reset_streak = prev_updated_at and (now - prev_updated_at) > WATCH_PROXY_FAILURE_STREAK_WINDOW_SECS
    failure_count = 0 if reset_streak else max(0, int(prev_meta.get("failure_count") or 0))
    no_data_failure_count = 0 if reset_streak else max(0, int(prev_meta.get("no_data_failure_count") or 0))
    lifetime_failure_count = max(
        0,
        int(prev_meta.get("lifetime_failure_count") or prev_meta.get("failure_count") or 0),
    )
    lifetime_no_data_failure_count = max(
        0,
        int(
            prev_meta.get("lifetime_no_data_failure_count")
            or prev_meta.get("no_data_failure_count")
            or 0
        ),
    )
    is_no_data_only_failure = _is_no_data_only_watch_batch_message(normalized_reason)
    failure_count += 1
    lifetime_failure_count += 1
    if is_no_data_only_failure:
        no_data_failure_count += 1
        lifetime_no_data_failure_count += 1
    else:
        no_data_failure_count = 0

    if is_no_data_only_failure:
        applied_cooldown_secs = max(60, int(cooldown_secs or WATCH_PROXY_NO_DATA_COOLDOWN_SECS))
        if no_data_failure_count >= WATCH_PROXY_NO_DATA_QUARANTINE_THRESHOLD:
            applied_cooldown_secs = max(applied_cooldown_secs, WATCH_PROXY_NO_DATA_QUARANTINE_SECS)
    elif failure_count >= 2:
        applied_cooldown_secs = max(
            60,
            int(cooldown_secs or WATCH_PROXY_REPEAT_FAILURE_BACKOFF_SECS),
        )
    else:
        applied_cooldown_secs = max(60, int(cooldown_secs or WATCH_PROXY_COOLDOWN_SECS))

    until_ts = now + applied_cooldown_secs
    state[proxy] = {
        "until_ts": until_ts,
        "reason": normalized_reason[:240],
        "updated_at": now,
        "failure_count": failure_count,
        "no_data_failure_count": no_data_failure_count,
        "lifetime_failure_count": lifetime_failure_count,
        "lifetime_no_data_failure_count": lifetime_no_data_failure_count,
    }
    _save_watch_proxy_state(state)
    logging.warning(
        "⚠️ monitor_watchlist: cooling down proxy=%s for %ss after batch failure (%s) [failures=%s no_data_failures=%s lifetime_no_data_failures=%s]",
        _describe_proxy(proxy),
        int(until_ts - now),
        normalized_reason[:160],
        failure_count,
        no_data_failure_count,
        lifetime_no_data_failure_count,
    )


def _mark_watch_proxy_healthy(proxy: str | None) -> None:
    if not proxy:
        return
    state = _load_watch_proxy_state()
    prev_meta = state.get(proxy)
    if proxy not in state:
        return
    lifetime_failure_count = max(
        0,
        int((prev_meta or {}).get("lifetime_failure_count") or (prev_meta or {}).get("failure_count") or 0),
    )
    lifetime_no_data_failure_count = max(
        0,
        int(
            (prev_meta or {}).get("lifetime_no_data_failure_count")
            or (prev_meta or {}).get("no_data_failure_count")
            or 0
        ),
    )
    if lifetime_failure_count == 0 and lifetime_no_data_failure_count == 0:
        state.pop(proxy, None)
    else:
        state[proxy] = {
            "until_ts": 0,
            "reason": "recovered after successful batch",
            "updated_at": float((prev_meta or {}).get("updated_at") or 0),
            "failure_count": 0,
            "no_data_failure_count": 0,
            "lifetime_failure_count": lifetime_failure_count,
            "lifetime_no_data_failure_count": lifetime_no_data_failure_count,
            "last_success_at": time.time(),
        }
    _save_watch_proxy_state(state)
    logging.info(
        "⏱️ monitor_watchlist: clearing cooldown state for recovered proxy=%s after a clean batch success",
        _describe_proxy(proxy),
    )


def _load_watch_proxies() -> list[str]:
    proxy_path = Path(BASE_DIR) / "proxies.txt"
    if not proxy_path.exists():
        return []
    out: list[str] = []
    seen = set()
    try:
        for line in proxy_path.read_text(encoding="utf-8").splitlines():
            proxy = _normalize_proxy_line(line)
            if not proxy or proxy in seen:
                continue
            seen.add(proxy)
            out.append(proxy)
    except Exception:
        logging.exception("monitor_watchlist: failed reading proxies file at %s", proxy_path)
        return []
    raw_state = _load_watch_proxy_state()
    state = _prune_watch_proxy_state(raw_state)
    now = time.time()
    cooled_down: list[str] = []
    if state != raw_state:
        _save_watch_proxy_state(state)
    if state:
        for proxy, meta in state.items():
            until_ts = float((meta or {}).get("until_ts") or 0)
            if until_ts > now:
                cooled_down.append(proxy)
    eligible = [proxy for proxy in out if float((state.get(proxy) or {}).get("until_ts") or 0) <= now]
    if cooled_down and eligible:
        logging.info(
            "⏱️ monitor_watchlist: skipping %s cooled-down proxies; %s eligible remain",
            len(cooled_down),
            len(eligible),
        )
        out = eligible
    elif cooled_down and not eligible:
        logging.warning(
            "⚠️ monitor_watchlist: all proxies are on cooldown; reusing cooled-down proxies to avoid a full monitoring stall",
        )
    if eligible:
        random.shuffle(eligible)
        # Preserve the shuffled order for equally healthy proxies so the
        # monitor rotates across the pool instead of repeatedly reusing the
        # same lexicographically earliest subset.
        eligible.sort(key=lambda proxy: _proxy_health_sort_key(proxy, state))
        out = eligible
    else:
        random.shuffle(out)
    return out

# ─── Cached stores_by_state.json ─────────────────────────────────────────────
STORES_BY_STATE: dict = {}
STORE_META_BY_ID: dict[str, dict] = {}
def _load_store_cache():
    global STORES_BY_STATE, STORE_META_BY_ID
    try:
        with open(STORES_JSON_PATH, "r") as f:
            STORES_BY_STATE = json.load(f)
        STORE_META_BY_ID = {}
        for _state, lst in STORES_BY_STATE.items():
            for s in lst:
                sid = str(s.get("storeId", "")).strip()
                if sid:
                    STORE_META_BY_ID[sid] = s
    except Exception as e:
        logging.error(f"Failed to load {STORES_JSON_PATH}: {e}", exc_info=True)
        STORES_BY_STATE = {}
        STORE_META_BY_ID = {}


def get_stores_by_state() -> dict:
    """
    The parsed store list, loaded once.

    Three call sites used to `open("stores_by_state.json")` directly. That was
    wrong twice over: the path is CWD-relative, so it raises under any working
    directory but the repo root; and the file is ~357 KB, so every /getdeals and
    every /iteminfo re-read and re-parsed it on the request path for a single
    ZIP lookup.
    """
    if not STORES_BY_STATE:
        _load_store_cache()
    return STORES_BY_STATE


def get_store_meta(store_id: str) -> dict:
    """Metadata for one store id, or {} -- via the same cache."""
    if not STORE_META_BY_ID:
        _load_store_cache()
    return STORE_META_BY_ID.get(str(store_id).strip(), {})

# ─── Metrics (lightweight counters) ──────────────────────────────────────────
_metrics = {"scans_started": 0, "scans_failed": 0, "jsonl_timeouts": 0, "discord_429s": 0}
_metrics_lock = threading.Lock()
_metrics_last_flush_ts = 0.0


def _flush_metrics_locked(now: float) -> None:
    global _metrics_last_flush_ts
    metrics_path = Path(METRICS_LOG_PATH)
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    with metrics_path.open("a", encoding="utf-8") as mf:
        mf.write(json.dumps({"ts": now, **_metrics}) + "\n")
    _metrics_last_flush_ts = now


def _watch_failed_count() -> int:
    """Snapshot of failed scans, for measuring what a watchlist tick achieved."""
    try:
        with _metrics_lock:
            return int(_metrics.get("scans_failed", 0))
    except Exception:
        return 0


def _inc(name: str, delta: int = 1):
    now = time.time()
    try:
        with _metrics_lock:
            _metrics[name] = _metrics.get(name, 0) + delta
            should_flush = (
                _metrics[name] % 50 == 0
                or (now - _metrics_last_flush_ts) >= METRICS_FLUSH_INTERVAL_SECS
            )
            if should_flush:
                _flush_metrics_locked(now)
    except Exception:
        logging.exception("Failed to flush metrics to %s", METRICS_LOG_PATH)


def _write_metrics_snapshot() -> None:
    now = time.time()
    try:
        with _metrics_lock:
            _flush_metrics_locked(now)
    except Exception:
        logging.exception("Failed to write metrics snapshot to %s", METRICS_LOG_PATH)

# ─── Fast tail for JSONL files ───────────────────────────────────────────────
def tail_last_json(path: str):
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            if size == 0:
                return None
            chunk = 4096
            data = b""
            while size > 0 and b"\n" not in data:
                step = min(chunk, size)
                size -= step
                f.seek(size)
                data = f.read(step) + data
            last = (data.splitlines()[-1:] or [b""])[0]
        return json.loads(last.decode("utf-8", "ignore"))
    except Exception:
        return None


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


def _classify_scanner_output_file(path: str) -> str:
    try:
        if not os.path.exists(path):
            return "missing"
        if os.path.getsize(path) <= 0:
            return "empty"
    except OSError:
        return "missing"
    return "present"

# ─── Adaptive scanner dispatch (weighted interactive/background queues) ─────
async def run_scanner(
    cmd: list[str],
    *,
    timeout: int | None = None,
    priority: str = "interactive",
    user_id: str = "system",
    cleanup_paths: list[str] | None = None,
    cwd: str | None = None,
    requested_browsers: int | None = None,
):
    if requested_browsers is None:
        requested_browsers = command_requested_browsers(cmd) if "--browser" in cmd else 0
        if requested_browsers <= 1 and "--browser" in cmd:
            requested_browsers = (
                DEFAULT_BACKGROUND_MULTI_BROWSER
                if priority == "background"
                else DEFAULT_INTERACTIVE_MULTI_BROWSER
            )
    return await run_script_async(
        cmd,
        timeout=timeout or SUBPROC_TIMEOUT_SECS,
        priority=priority,
        user_id=str(user_id or "system"),
        cleanup_paths=cleanup_paths,
        cwd=cwd,
        requested_browsers=requested_browsers,
    )



# ─── Admin API (REMOVED - consolidated into flask_app.py) ─────────────────
# The duplicate Flask admin API was causing resource contention with the main
# Flask app and contributing to the Cloudflare 522 timeouts. Admin endpoints
# are now served from flask_app.py on the main port.
#
# If you need bot-specific API endpoints, add them to flask_app.py's admin_bp
# blueprint and use asyncio.run_coroutine_threadsafe() to interact with the bot.


# ─── Helper for price formatting ──────────────────────────────────────────
def fmt_price(v):
    if isinstance(v, (int, float)):
        return f"${v:.2f}"
    return str(v)

# ─── Decorator to enforce tier-based access ───────────────────────────────
async def _has_access(interaction: discord.Interaction) -> bool:
    """
    Tier check for the component router.

    ``require_access`` is a decorator and only fits a command. The DM buttons
    reach the same scan pipelines through ``_route_component_interactions``,
    so they need the same answer from the same place -- a gate the buttons
    route around is not a gate.
    """
    if get_user_tier(interaction) == "none":
        try:
            await interaction.response.send_message(
                "❌ You do not have access.", ephemeral=True
            )
        except discord.InteractionResponded:
            await safe_followup_send(
                interaction, content="❌ You do not have access.", ephemeral=True
            )
        except Exception:
            logging.warning("[access] could not tell user %s they lack access", interaction.user.id)
        return False
    return True


def require_access(func):
    from functools import wraps
    @wraps(func)
    async def wrapper(interaction: discord.Interaction, *a, **k):
        # Defer early for /iteminfo to avoid interaction expiry
        try:
            if interaction.command and interaction.command.name == "iteminfo":
                if not interaction.response.is_done():
                    await interaction.response.defer(ephemeral=True)
        except discord.NotFound:
            logging.warning("[ITEMINFO] Interaction expired before defer.")
            return
        if get_user_tier(interaction) == "none":
            await safe_followup_send(interaction, content="❌ You do not have access.", ephemeral=True)
            return
        return await func(interaction, *a, **k)
    return wrapper



def ensure_db_schema():
    """Ensure DB schema exists and is forward-compatible with newer code."""
    try:
        conn = get_db()
        cur  = conn.cursor()

        # Basic SQLite pragmas for better concurrency
        try:
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("PRAGMA busy_timeout=5000;")
        except Exception:
            pass

        # Create watchlist table if it doesn't exist yet (new installs)
        # NOTE: Keep this aligned with the columns used throughout the bot.
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS watchlist (
                user_id TEXT NOT NULL,
                item_id TEXT NOT NULL,
                store_id TEXT NOT NULL,

                brand_name TEXT,
                product_label TEXT,
                item_url TEXT,
                image_url TEXT,
                upc TEXT,
                store_zip_code TEXT,

                original_price REAL,
                dollar_off REAL,
                percentage_off REAL,
                clearance_price REAL,

                in_store_stock INTEGER,
                aisle TEXT,
                bay TEXT,
                location_desc TEXT,

                last_notified TEXT,

                -- Forward-compat columns (older DBs may be missing these)
                current_value REAL,
                current_clearance_value REAL
            )
            """
        )

        # --- Lightweight migrations for older DBs ---
        # Some code paths (ex: AddToWatchlistView) may reference newer columns.
        # If the DB was created by an older version, SQLite will throw:
        #   OperationalError: table watchlist has no column named current_clearance_value
        # We fix that by adding the missing columns at startup.
        try:
            existing_cols = {
                row[1]
                for row in conn.execute("PRAGMA table_info(watchlist);").fetchall()
            }
        except Exception:
            existing_cols = set()

        migrations = {
            # Prices tracked as "current_*" by some versions of the bot
            "current_value": "REAL",
            "current_clearance_value": "REAL",
        }

        for col, col_type in migrations.items():
            if col not in existing_cols:
                try:
                    cur.execute(f"ALTER TABLE watchlist ADD COLUMN {col} {col_type}")
                except Exception:
                    # If another process added it concurrently or SQLite rejects for any reason,
                    # ignore and continue.
                    pass

        # Legacy compatibility: some old DBs used `current_original_value`.
        # If both exist, backfill current_value once.
        if "current_original_value" in existing_cols:
            try:
                cur.execute(
                    """
                    UPDATE watchlist
                       SET current_value = COALESCE(current_value, current_original_value)
                     WHERE current_value IS NULL
                    """
                )
            except Exception:
                pass

        # Indexes (idempotent)
        cur.execute("CREATE UNIQUE INDEX IF NOT EXISTS uq_watch ON watchlist(user_id, item_id, store_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS ix_watch_user ON watchlist(user_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS ix_watch_item ON watchlist(item_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS ix_watch_store ON watchlist(store_id)")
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
        # Quota persistence table (survives bot restarts)
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS usage_quotas (
                user_id    TEXT NOT NULL,
                quota_type TEXT NOT NULL,
                week_start TEXT,
                count_1    INTEGER DEFAULT 0,
                count_2    INTEGER DEFAULT 0,
                last_used  TEXT,
                PRIMARY KEY (user_id, quota_type)
            )
            """
        )

        default_admin_settings = {
            "infinite_scans_enabled": "0",
            "scanall_enabled": "0",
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

        conn.commit()
        conn.close()
    except Exception as e:
        logging.error(f"ensure_db_schema failed: {e}", exc_info=True)


# ─── Quota persistence (write-through cache) ──────────────────────────────
def _load_usage_from_db():
    """Load persisted quotas into in-memory dicts on startup."""
    try:
        conn = get_db()
        for row in conn.execute("SELECT user_id, week_start, count_1 FROM usage_quotas WHERE quota_type='getdeals'"):
            usage_getdeals[row["user_id"]] = {"week_start": row["week_start"], "count": row["count_1"]}
        for row in conn.execute("SELECT user_id, week_start, count_1, count_2 FROM usage_quotas WHERE quota_type='iteminfo'"):
            usage_iteminfo_flags[row["user_id"]] = {
                "week_start": row["week_start"], "state": row["count_1"], "scanall": row["count_2"]
            }
        for row in conn.execute("SELECT user_id, last_used FROM usage_quotas WHERE quota_type='iteminfo_cooldown' AND last_used IS NOT NULL"):
            try:
                iteminfo_last_command[row["user_id"]] = datetime.fromisoformat(row["last_used"])
            except (ValueError, TypeError):
                pass
        conn.close()
        logging.info("Loaded usage quotas from DB: %d getdeals, %d iteminfo, %d cooldowns",
                     len(usage_getdeals), len(usage_iteminfo_flags), len(iteminfo_last_command))
    except Exception:
        logging.exception("Failed to load usage quotas from DB (starting fresh)")


def _save_usage_getdeals(user_id: str):
    """Persist a single user's getdeals quota to DB."""
    entry = usage_getdeals.get(user_id)
    if not entry:
        return
    try:
        conn = get_db()
        conn.execute(
            "INSERT OR REPLACE INTO usage_quotas (user_id, quota_type, week_start, count_1) VALUES (?, 'getdeals', ?, ?)",
            (user_id, entry["week_start"], entry["count"]),
        )
        conn.commit()
        conn.close()
    except Exception:
        logging.exception("Failed to persist getdeals quota for user %s", user_id)


def _save_usage_iteminfo(user_id: str):
    """Persist a single user's iteminfo quota to DB."""
    entry = usage_iteminfo_flags.get(user_id)
    if not entry:
        return
    try:
        conn = get_db()
        conn.execute(
            "INSERT OR REPLACE INTO usage_quotas (user_id, quota_type, week_start, count_1, count_2) VALUES (?, 'iteminfo', ?, ?, ?)",
            (user_id, entry["week_start"], entry["state"], entry["scanall"]),
        )
        conn.commit()
        conn.close()
    except Exception:
        logging.exception("Failed to persist iteminfo quota for user %s", user_id)


def _save_iteminfo_cooldown(user_id: str):
    """Persist a single user's iteminfo cooldown timestamp to DB."""
    ts = iteminfo_last_command.get(user_id)
    if not ts:
        return
    try:
        conn = get_db()
        conn.execute(
            "INSERT OR REPLACE INTO usage_quotas (user_id, quota_type, last_used) VALUES (?, 'iteminfo_cooldown', ?)",
            (user_id, ts.isoformat()),
        )
        conn.commit()
        conn.close()
    except Exception:
        logging.exception("Failed to persist iteminfo cooldown for user %s", user_id)


def _get_admin_setting_raw(key: str, default: str) -> str:
    conn = get_db()
    try:
        cur = conn.cursor()
        cur.execute("SELECT value FROM admin_settings WHERE key=?", (key,))
        row = cur.fetchone()
        if row is None:
            return default
        try:
            return str(row[0])
        except Exception:
            try:
                return str(row["value"])
            except Exception:
                return default
    except Exception:
        return default
    finally:
        conn.close()


def _admin_setting_bool(key: str, default: bool = False) -> bool:
    raw = _get_admin_setting_raw(key, "1" if default else "0").strip().lower()
    return raw in ("1", "true", "yes", "on")


def _admin_setting_int(key: str, default: int) -> int:
    raw = _get_admin_setting_raw(key, str(default))
    try:
        return int(raw)
    except Exception:
        return int(default)


def runtime_scanall_enabled() -> bool:
    return _admin_setting_bool("scanall_enabled", SCANALL_ENABLED)


def runtime_infinite_scans_enabled() -> bool:
    return _admin_setting_bool("infinite_scans_enabled", False)


def runtime_iteminfo_limits_for_tier(tier: str) -> tuple[int, int, int]:
    if tier == "national":
        return (
            _admin_setting_int("national_iteminfo_cooldown", National_ITEMINFO_COOLDOWN),
            _admin_setting_int("national_iteminfo_state_limit", National_ITEMINFO_STATE_WEEKLY_LIMIT),
            _admin_setting_int("national_iteminfo_scanall_limit", National_ITEMINFO_SCANALL_WEEKLY_LIMIT),
        )
    if tier == "state":
        return (
            _admin_setting_int("state_iteminfo_cooldown", state_ITEMINFO_COOLDOWN),
            _admin_setting_int("state_iteminfo_state_limit", state_ITEMINFO_STATE_WEEKLY_LIMIT),
            _admin_setting_int("state_iteminfo_scanall_limit", state_ITEMINFO_SCANALL_WEEKLY_LIMIT),
        )
    return (
        _admin_setting_int("basic_iteminfo_cooldown", Basic_ITEMINFO_COOLDOWN),
        _admin_setting_int("basic_iteminfo_state_limit", Basic_ITEMINFO_STATE_DAILY_LIMIT),
        _admin_setting_int("basic_iteminfo_scanall_limit", Basic_ITEMINFO_SCANALL_DAILY_LIMIT),
    )


def log_user_activity_event(
    *,
    source: str,
    action: str,
    user_id: str,
    username: str = "",
    guild_id: str = "",
    details: dict | None = None,
    output_link: str = "",
) -> None:
    conn = get_db()
    try:
        safe_details = json.dumps(details or {}, ensure_ascii=False)
        conn.execute(
            """
            INSERT INTO user_activity_log(
                source, user_id, username, guild_id, action, details_json, output_link, ip, user_agent
            ) VALUES(?,?,?,?,?,?,?,?,?)
            """,
            (
                str(source),
                str(user_id),
                str(username),
                str(guild_id),
                str(action),
                safe_details,
                str(output_link),
                "",
                "",
            ),
        )
        conn.commit()
    except Exception:
        pass
    finally:
        conn.close()


def parse_channels(env_var_name: str) -> list[int]:
    return [
        int(ch.strip())
        for ch in os.getenv(env_var_name, "").split(",")
        if ch.strip().isdigit()
    ]


def _admin_user_ids() -> set[str]:
    """Owner/admin Discord user IDs, parsed from the ADMIN env (comma-separated)."""
    return {a.strip() for a in (ADMIN or "").split(",") if a.strip()}


def is_admin_user(user_id) -> bool:
    """True when the given Discord user ID is configured as a bot admin/owner."""
    return str(user_id) in _admin_user_ids()

AUTO_DEALS_CHANNEL_50 = parse_channels("AUTO_DEALS_CHANNEL_50")
AUTO_DEALS_CHANNEL_60 = parse_channels("AUTO_DEALS_CHANNEL_60")
AUTO_DEALS_CHANNEL_70 = parse_channels("AUTO_DEALS_CHANNEL_70")
AUTO_DEALS_CHANNEL_80 = parse_channels("AUTO_DEALS_CHANNEL_80")
AUTO_DEALS_CHANNEL_90 = parse_channels("AUTO_DEALS_CHANNEL_90")

API_BASE            = "https://discord.com/api/v10"
# Channel IDs come from the environment so no server-specific IDs are baked in.
READ_DEALS_CHAN     = next(iter(parse_channels("READ_DEALS_CHANNEL")), 0)
READ_CLEARANCE_CHAN = next(iter(parse_channels("READ_CLEARANCE_CHANNEL")), 0)

AUTO_DEALS_CHANNELS = {
    90: AUTO_DEALS_CHANNEL_90,   # comma-separated channel IDs per discount threshold
    80: AUTO_DEALS_CHANNEL_80,
    70: AUTO_DEALS_CHANNEL_70,
    60: AUTO_DEALS_CHANNEL_60,
    50: AUTO_DEALS_CHANNEL_50,
}
# sort descending by threshold
THRESHOLDS = sorted(AUTO_DEALS_CHANNELS.items(), key=lambda kv: kv[0], reverse=True)

# Shared HTTP client (connection pooling)
HTTP_TIMEOUT = httpx.Timeout(connect=10.0, read=20.0, write=20.0, pool=10.0)
HTTP_LIMITS  = httpx.Limits(max_connections=100, max_keepalive_connections=20)
HTTP = httpx.AsyncClient(timeout=HTTP_TIMEOUT, limits=HTTP_LIMITS, http2=True)


class DmMonitorButtonView(discord.ui.View):
    """
    A persistent View that holds a single "🔔 Monitor" button.
    Clicking it will add that item (SKU) at all in-stock stores to the watchlist.
    """
    def __init__(self, *, sku: str):
        super().__init__(timeout=None)  # Never times out
        self.sku = sku

        btn = discord.ui.Button(
            label="🔔 Monitor",
            style=discord.ButtonStyle.primary,
            custom_id=f"monitor:{self.sku}"
        )
        self.add_item(btn)


class CheckStockButtonView(discord.ui.View):
    """
    View with a single persistent "🔍 Check Stock" button.
    """
    def __init__(self, *, sku: str):
        super().__init__(timeout=None)
        self.sku = sku
        btn = discord.ui.Button(
            label="🔍 Check Stock",
            style=discord.ButtonStyle.primary,
            custom_id=f"checkstock:{self.sku}"
        )
        self.add_item(btn)


_scan_rate_limiter = ScanRateLimiter(get_db)


def _scan_limits_exempt(interaction: discord.Interaction) -> bool:
    """Admins and unlimited installs are not rate limited.

    Same exemptions the getdeals and iteminfo quotas already use, so there is
    one answer to "who is exempt" rather than two that can drift apart.
    """
    if runtime_infinite_scans_enabled():
        return True
    if is_admin_user(interaction.user.id):
        return True
    try:
        return get_user_tier(interaction) in ("admin", "unlimited")
    except Exception:
        return False


async def _claim_scan_slot(interaction: discord.Interaction, action: str) -> bool:
    """Take one scan off the user's allowance. False means: already answered.

    Claimed at the point the scan is *requested*, not when it finishes, so a
    queued or slow scan still counts against the person who asked for it --
    otherwise holding the queue open would be the cheapest way to spam.
    """
    if _scan_limits_exempt(interaction):
        return True

    hit = await asyncio.to_thread(
        _scan_rate_limiter.claim, str(interaction.user.id), action
    )
    if hit is None:
        return True

    logging.info(
        "[ratelimit] user=%s action=%s refused by %s rule (retry in %ss)",
        interaction.user.id, action, hit.rule, hit.retry_after,
    )
    try:
        if interaction.response.is_done():
            await interaction.followup.send(hit.message, ephemeral=True)
        else:
            await interaction.response.send_message(hit.message, ephemeral=True)
    except Exception:
        logging.exception("Failed to deliver rate-limit notice")
    return False


def _load_store_meta(store_search_file: str) -> dict:
    """Map storeId -> the store record find_stores.py wrote."""
    meta: dict[str, dict] = {}
    if not os.path.exists(store_search_file):
        return meta
    try:
        with open(store_search_file, "r") as f:
            store_data = json.load(f)
        for s in store_data.get("stores", []):
            sid = str(s.get("storeId", ""))
            if sid:
                meta[sid] = s
    except (json.JSONDecodeError, OSError) as e:
        logging.warning("Failed to parse store metadata file: %s", e)
    return meta


def _store_zip(store_meta: dict, store_id: str, fallback_zip: str) -> str:
    """The store's own postal code, which is what the item query wants."""
    addr = (store_meta.get(store_id) or {}).get("address") or {}
    postal = str(addr.get("postalCode") or "").strip()
    # Home Depot hands back ZIP+4 for some stores; the query takes five digits.
    postal = postal.split("-", 1)[0]
    return postal if len(postal) == 5 and postal.isdigit() else str(fallback_zip)


def _read_jsonl_rows(path: str) -> list[dict]:
    rows: list[dict] = []
    if not path or not os.path.exists(path):
        return rows
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    except OSError as e:
        logging.warning("Could not read scan rows from %s: %s", path, e)
    return rows


def _failed_pair_count(summary_file: str) -> int | None:
    """How many store/zip pairs never answered. None when unknown."""
    if not summary_file or not os.path.exists(summary_file):
        return None
    try:
        with open(summary_file, "r", encoding="utf-8") as f:
            return int(json.load(f).get("failedPairs"))
    except (json.JSONDecodeError, OSError, TypeError, ValueError):
        return None


async def _scan_item_across_stores(
    *,
    sku: str,
    store_ids: list[str],
    store_meta: dict,
    fallback_zip: str,
    user_id: str,
    unique_id: str,
    temp_outputs: list[str],
) -> tuple[list[tuple[str, dict]], bool]:
    """Look one item up at several stores, and say whether we were blocked.

    Two changes from the per-store subprocess this replaces.

    First, all the stores go into a single run. The scanner already takes a
    pairs file, and the browser transport puts every pair through one session,
    so eight stores cost one browser instead of eight -- each of which measured
    around 675MB.

    Second, there is a fallback. The plain API path is the cheap one but Home
    Depot answers it with HTTP 206 and a "Generic errors" body once it decides
    the caller is a bot, and from a burnt IP that is nearly every request. When
    stores come back unresolved we re-run just those through the browser, which
    is the same shape /iteminfo already uses for a state scan.

    Returns (rows, all_blocked); all_blocked is True when nothing resolved and
    the failures were refusals rather than genuine absences.
    """
    pairs = [
        {"storeId": sid, "zipCode": _store_zip(store_meta, sid, fallback_zip)}
        for sid in store_ids
    ]

    def _rt(prefix: str, suffix: str) -> str:
        path = make_runtime_file_path(
            prefix=f"{prefix}_{user_id}_{unique_id}",
            suffix=suffix,
            namespace="iteminfo",
        )
        temp_outputs.append(path)
        return path

    pairs_file = _rt("checkstock_pairs", ".json")
    api_out = _rt("checkstock_api", ".jsonl")
    api_summary = _rt("checkstock_api.summary", ".json")
    api_failed = _rt("checkstock_api.failed_pairs", ".json")

    try:
        with open(pairs_file, "w", encoding="utf-8") as f:
            json.dump({"pairs": pairs}, f)
    except OSError as e:
        logging.warning("Could not write pairs file for %s: %s", sku, e)
        return [], False

    await run_scanner(
        [
            sys.executable, ITEMSEARCH_SCRIPT,
            "--item", sku,
            "--storeid", store_ids[0],
            "--pairs-file", pairs_file,
            "--user-id", f"{user_id}-{sku}-{unique_id}",
            "--out", api_out,
            "--summary-out", api_summary,
            "--failed-pairs-out", api_failed,
        ],
        user_id=user_id,
        priority="interactive",
        cwd=BASE_DIR,
    )

    rows = {str(r.get("storeId")): r for r in _read_jsonl_rows(api_out) if r.get("storeId")}
    unresolved = _failed_pair_count(api_summary)

    # Retry the stores that never answered, through the browser.
    if unresolved and os.path.exists(api_failed):
        browser_out = _rt("checkstock_browser", ".jsonl")
        browser_summary = _rt("checkstock_browser.summary", ".json")
        logging.info(
            "[checkstock] API left %d/%d store(s) unresolved for item %s; "
            "retrying those through the browser",
            unresolved, len(pairs), sku,
        )
        await run_scanner(
            [
                sys.executable, ITEMSEARCH_SCRIPT,
                "--item", sku,
                "--storeid", store_ids[0],
                "--pairs-file", api_failed,
                "--user-id", f"{user_id}-{sku}-{unique_id}.browser",
                "--out", browser_out,
                "--summary-out", browser_summary,
                "--browser",
                "--multi-browser", "1",
            ],
            user_id=user_id,
            priority="interactive",
            # One session, deliberately. run_scanner otherwise promotes an
            # interactive --browser run to DEFAULT_INTERACTIVE_MULTI_BROWSER (4),
            # and at the ~675MB a session measured that is 2.7GB for one click --
            # two people clicking at once would exceed the container's 5G limit.
            # A single session already covers every store in one batch; it took
            # 31s for three, which is well inside what a button can wait for.
            requested_browsers=1,
            cwd=BASE_DIR,
        )
        for r in _read_jsonl_rows(browser_out):
            sid = str(r.get("storeId") or "")
            if sid:
                rows.setdefault(sid, r)
        unresolved = _failed_pair_count(browser_summary)

    ordered = [(sid, rows[sid]) for sid in store_ids if sid in rows]
    # Nothing resolved and every pair was refused: a block, not an empty shelf.
    all_blocked = not ordered and bool(unresolved)
    return ordered, all_blocked


async def _perform_checkstock_and_dm(interaction: discord.Interaction, sku: str):
    """
    - Runs find_stores.py (with unique UUID) to get nearest stores.
    - Runs itemsearch.py for each store.
    - Sends a DM embed when done.
    - Edits the original ephemeral "Checking stock…" message to "✅ Check your DMs!".
    """
    user = interaction.user
    user_id = str(user.id)

    # Look up default ZIP
    conn = get_db()
    cur = conn.cursor()
    cur.execute("SELECT zip_code FROM user_settings WHERE user_id = ?", (user_id,))
    row = cur.fetchone()
    conn.close()
    if not row or not row["zip_code"]:
        try:
            await interaction.edit_original_response(
                content="❌ You have no default ZIP set. Please run `/start` first."
            )
        except Exception:
            pass
        return

    default_zip = row["zip_code"]

    # Attempt to open DM channel
    try:
        dm_channel = await user.create_dm()
    except Exception as e:
        logging.warning("Could not create DM channel for user %s: %s", user_id, e)
        try:
            await interaction.edit_original_response(
                content="❌ I cannot DM you. Please open your DMs and try again."
            )
        except Exception:
            pass
        return

    # Run find_stores.py with a unique UUID suffix
    unique_id = uuid.uuid4().hex
    unique_store_file = make_runtime_file_path(
        prefix=f"store_search_output_{user_id}_{unique_id}",
        suffix=".json",
        namespace="iteminfo",
    )
    temp_outputs: list[str] = [unique_store_file]

    find_result = await run_managed_subprocess_async(
        cmd=[sys.executable, script_path("find_stores.py"), user_id, default_zip, unique_store_file],
        timeout=90,
        cwd=BASE_DIR,
    )
    stdout = find_result.get("stdout", "")
    stderr = find_result.get("stderr", "")
    if find_result.get("returncode") != 0:
        try:
            await dm_channel.send(f"❌ Error finding stores:\n```\n{stderr}\n```")
        except Exception:
            pass
        cleanup_runtime_artifacts(temp_outputs)
        return

    # Parse up to 8 store IDs from stdout
    final_store_ids = []
    for line in stdout.splitlines():
        if ":" in line:
            sid = line.split(":", 1)[0].strip()
            final_store_ids.append(sid)
    final_store_ids = list(dict.fromkeys(final_store_ids))[:8]
    if not final_store_ids:
        try:
            await dm_channel.send("❌ No nearby stores found for your default ZIP.")
        except Exception:
            pass
        cleanup_runtime_artifacts(temp_outputs)
        return

    # Load the store metadata up front: the scan needs each store's own ZIP to
    # build one multi-store request, and the embed needs the addresses later.
    store_meta: dict[str, dict] = _load_store_meta(unique_store_file)

    results, all_blocked = await _scan_item_across_stores(
        sku=sku,
        store_ids=final_store_ids,
        store_meta=store_meta,
        fallback_zip=default_zip,
        user_id=user_id,
        unique_id=unique_id,
        temp_outputs=temp_outputs,
    )

    if not results:
        # "Blocked" and "not stocked here" are different answers and deserve
        # different messages. Home Depot answers a blocked request with HTTP 206
        # and a "Generic errors" body, which used to be reported to the user as
        # "no data found" -- telling them an item is not on clearance when in
        # fact nobody ever got to look.
        try:
            if all_blocked:
                await dm_channel.send(
                    "⚠️ Home Depot blocked every request for that item just now, "
                    "so I could not check your stores. This is usually temporary "
                    "— try again in a few minutes."
                )
            else:
                await dm_channel.send("❌ No data found for that item in your nearby stores.")
        except Exception:
            pass
        cleanup_runtime_artifacts(temp_outputs)
        # Finally, edit the ephemeral to indicate completion (even if no results)
        try:
            await interaction.edit_original_response(
                content="✅ Check your DMs!"
            )
        except Exception:
            pass
        return

    # Build a DM embed using the first result’s metadata
    first_data = results[0][1]
    brand = first_data.get("brandName", "Unknown Brand")
    product_label = first_data.get("productLabel", "Unknown Product")
    item_url = first_data.get("itemUrl", "#")
    image_url = first_data.get("imageUrl", None)

    dm_embed = Embed(
        title=f"{brand} – {product_label}",
        url=item_url,
        color=Color.orange(),
        description=f"Stock check for Item **{sku}** near ZIP **{default_zip}**"
    )
    if image_url:
        dm_embed.set_thumbnail(url=image_url)

    try:
        os.remove(unique_store_file)
    except OSError:
        pass

    # Add one field per store
    for store_id, data in results:
        raw_value = data.get("value", "N/A")
        raw_clr = data.get("clearanceValue", "N/A")
        raw_stock = data.get("inStoreStock", "N/A")

        inv_display = "❌" if (
            isinstance(raw_stock, str) and raw_stock.lower() in {"out of stock", "0"}
        ) else str(raw_stock)

        discount_str = "N/A"
        try:
            orig_val = float(data.get("value", 0))
            clr_val = float(data.get("clearanceValue", 0))
            if orig_val > 0:
                pct_off = int(round(((orig_val - clr_val) / orig_val) * 100))
                circle = "🟢" if pct_off > 0 else "🔴"
                discount_str = f"{pct_off}% off {circle}"
            else:
                discount_str = "100% off 🔥"
        except (ValueError, TypeError, ZeroDivisionError):
            if isinstance(raw_clr, str) and raw_clr.lower() == "potential penny":
                discount_str = "100% off 🔥"

        meta = store_meta.get(store_id, {})
        addr = meta.get("address", {})
        street = addr.get("street", "Unknown St")
        city = addr.get("city", "")
        state_abbrev = addr.get("state", "")
        postal = addr.get("postalCode", "")
        phone = meta.get("phone", "N/A")

        full_address = f"{street}, {city}, {state_abbrev}, {postal}".strip().rstrip(",")
        query = urllib.parse.quote(full_address)
        maps_url = f"https://www.google.com/maps/search/?api=1&query={query}"
        address_line = f"[{full_address}]({maps_url})"

        dist = meta.get("distance", None)
        distance_line = f"{round(float(dist), 2)} miles away" if dist is not None else ""

        header_city = city or "Unknown City"
        header_state = state_abbrev or ""
        heading = f"{store_id} – {header_city}, {header_state}".strip().rstrip(",")

        field_lines = [
            f"**{address_line}**",
            f"**Phone:** {phone}",
            f"**Original Price:** {fmt_price(raw_value)}",
            f"**Clearance Price:** {fmt_price(raw_clr)}",
            f"**Inventory:** {inv_display}",
            f"**Discount:** {discount_str}"
        ]
        if distance_line:
            field_lines.append(f"📍 {distance_line}")

        dm_embed.add_field(name=heading, value="\n".join(field_lines), inline=False)

    dm_embed.add_field(name="Item ID", value=sku, inline=True)
    dm_embed.add_field(name="Search Key", value=default_zip, inline=True)

    # Send the DM
    try:
        await user.send(embed=dm_embed, view=DmMonitorButtonView(sku=sku))
    except Exception as e:
        logging.warning("Error sending DM to user %s: %s", user_id, e)
        try:
            await user.send("❌ Unable to send DM. Please enable DMs from this bot.")
        except Exception:
            pass

    # Finally, edit the original ephemeral "Checking stock…" to "✅ Check your DMs!"
    try:
        await interaction.edit_original_response(
            content="✅ Check your DMs!"
        )
    except Exception:
        pass
    finally:
        cleanup_runtime_artifacts(temp_outputs)


async def _handle_monitor_click(interaction: discord.Interaction, sku: str):
    user = interaction.user
    user_id = str(user.id)
    await interaction.response.send_message("Adding...", ephemeral=True)

    conn = get_db()
    cur = conn.cursor()
    cur.execute("SELECT zip_code FROM user_settings WHERE user_id = ?", (user_id,))
    row = cur.fetchone()
    conn.close()
    if not row or not row["zip_code"]:
        await interaction.edit_original_response(content="❌ You have no default ZIP set. Please run `/start` first.")
        return
    default_zip = row["zip_code"]

    # Find up to 8 nearby stores
    store_json = make_runtime_file_path(
        prefix=f"store_search_output_{user_id}",
        suffix=".json",
        namespace="iteminfo",
    )
    find_result = await run_managed_subprocess_async(
        cmd=[sys.executable, script_path("find_stores.py"), user_id, default_zip, store_json],
        timeout=90,
        cwd=BASE_DIR,
    )
    stdout = find_result.get("stdout", "")
    stderr = find_result.get("stderr", "")
    if find_result.get("returncode") != 0:
        await interaction.edit_original_response(content=f"❌ Error finding nearby stores:\n```\n{stderr}\n```")
        cleanup_runtime_artifacts([store_json])
        return
    final_store_ids = []
    for line in stdout.splitlines():
        if ":" in line:
            sid = line.split(":", 1)[0].strip()
            final_store_ids.append(sid)
    final_store_ids = list(dict.fromkeys(final_store_ids))[:8]
    cleanup_runtime_artifacts([store_json])
    if not final_store_ids:
        await interaction.edit_original_response(content="❌ No nearby stores found for your default ZIP.")
        return

    sem = asyncio.Semaphore(10)

    async def process_one(store_id: str) -> int:
        async with sem:
            composite_uid = f"{user_id}-{store_id}-{sku}"
            out_file = make_runtime_file_path(
                prefix=f"clearance_items_{composite_uid}",
                suffix=".jsonl",
                namespace="iteminfo",
            )
            await run_scanner(
                [
                    sys.executable, ITEMSEARCH_SCRIPT,
                    "--item", sku, "--storeid", store_id, "--user-id", composite_uid,
                    "--out", out_file,
                ],
                user_id=user_id,
                priority="interactive",
                cwd=BASE_DIR,
            )
            file_state = _classify_scanner_output_file(out_file)
            if file_state == "missing":
                _inc("jsonl_timeouts")
                cleanup_runtime_artifacts([out_file])
                return 0
            if file_state == "empty":
                cleanup_runtime_artifacts([out_file])
                return 0

            data = tail_last_json(out_file)
            try:
                os.remove(out_file)
            except Exception:
                pass
            if not data:
                return 0

            try:
                stock_int = int(data.get("inStoreStock", 0) or 0)
            except Exception:
                stock_int = 0
            if stock_int <= 0:
                return 0

            conn = None
            try:
                conn = get_db()
                cur = conn.cursor()
                cur.execute(
                    """
                    INSERT OR IGNORE INTO watchlist (
                        user_id,item_id,store_id,brand_name,product_label,item_url,image_url,upc,
                        store_zip_code,original_price,dollar_off,percentage_off,clearance_price,
                        in_store_stock,aisle,bay,location_desc,last_notified
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    (
                        user_id, sku, store_id,
                        data.get("brandName", ""), data.get("productLabel", ""), data.get("itemUrl", ""), data.get("imageUrl", ""), data.get("upc", ""),
                        data.get("storeZipCode", ""), data.get("value", None), data.get("dollarOff", None), data.get("percentageOff", None), data.get("clearanceValue", None),
                        stock_int, (data.get("AisleBay") or {}).get("Aisle"), (data.get("AisleBay") or {}).get("Bay"), (data.get("AisleBay") or {}).get("Location Description"),
                        datetime.utcnow().isoformat(),
                    ),
                )
                inserted = cur.rowcount > 0
                conn.commit()
                return 1 if inserted else 0
            except Exception:
                return 0
            finally:
                try:
                    conn.close()
                except Exception:
                    pass

    results = await asyncio.gather(*(process_one(s) for s in final_store_ids))
    added_count = sum(results)
    await interaction.edit_original_response(content=f"✅ Added item `{sku}` at **{added_count}** store(s) where in stock.")


@bot.listen("on_interaction")
async def _route_component_interactions(inter: discord.Interaction):
    try:
        if inter.type.name.lower() != "component":
            return
    except Exception:
        return
    data = getattr(inter, "data", None) or {}
    cid  = data.get("custom_id")
    if not cid:
        return

    # Out-of-stock decision buttons (sent via DM)
    # custom_id formats:
    #   watch:oos_remove:<user_id>:<item_id>:<store_id>
    #   watch:oos_keep:<user_id>:<item_id>:<store_id>
    if cid.startswith("watch:oos_"):
        parts = cid.split(":")
        if len(parts) != 5:
            return
        _, action, uid, item_id, store_id = parts
        # Only the owner can act on their watchlist entry
        if str(inter.user.id) != str(uid):
            try:
                await inter.response.send_message("❌ That button isn't for you.", ephemeral=bool(inter.guild))
            except Exception:
                pass
            return

        if action == "oos_remove":
            try:
                db = get_db()
                db.execute(
                    "DELETE FROM watchlist WHERE user_id=? AND item_id=? AND store_id=?",
                    (uid, item_id, store_id),
                )
                db.commit()
            except Exception:
                logging.exception("Failed to remove watchlist entry via oos_remove")
            finally:
                try:
                    db.close()
                except Exception:
                    pass
            try:
                await inter.response.send_message(
                    f"✅ Removed item `{item_id}` at store `{store_id}` from your watchlist.",
                    ephemeral=bool(inter.guild),
                )
            except Exception:
                pass
            return

        if action == "oos_keep":
            try:
                await inter.response.send_message(
                    f"✅ OK — I’ll keep monitoring item `{item_id}` at store `{store_id}`.",
                    ephemeral=bool(inter.guild),
                )
            except Exception:
                pass
            return

    if cid.startswith("monitor:"):
        sku = cid.split(":", 1)[1].strip()
        if not await _has_access(inter):
            return
        if not await _claim_scan_slot(inter, "watch"):
            return
        await _handle_monitor_click(inter, sku)
        return

    if cid.startswith("checkstock:"):
        sku = cid.split(":", 1)[1].strip()
        # Access first, then the rate limit: a user who may not scan at all
        # should not have a slot spent on them.
        if not await _has_access(inter):
            return
        # Charged before the "checking stock" acknowledgement, so a refusal is
        # the only thing the user sees rather than a promise we then break.
        if not await _claim_scan_slot(inter, "checkstock"):
            return
        try:
            await inter.response.send_message(f"🔎 Checking stock for item `{sku}`…", ephemeral=True)
        except discord.InteractionResponded:
            pass
        except Exception:
            pass
        asyncio.create_task(_perform_checkstock_and_dm(inter, sku))
        return








def _parse_price(v):
    if isinstance(v, str) and "potential penny" in v.lower():
        return 0.01
    try:
        return float(v)
    except (ValueError, TypeError):
        return None

def _chunked(seq, size):
    for i in range(0, len(seq), size):
        yield seq[i:i+size]


def _watchlist_batches(rows, size):
    """
    Group watch rows so duplicate scans collapse instead of repeating.

    Several users watching the same item at the same store need the *same*
    scan; only the notification differs, because each user has their own
    previously-seen prices. monitor_watchlist already computes that grouping
    (`unique_queries`, with the comment "same item+store only needs one API
    call") but the API path never used it and scanned every row.

    Rather than restructure the fetch/notify coupling in
    _process_watchlist_row, keep every row for one (item, store) inside a single
    batch. The batch runs its rows concurrently, so the first submission becomes
    the scheduler's leader and the rest attach to it as in-flight dedup
    followers -- one scan, N notifications. Split across batches they run
    sequentially instead, and only collide if the second happens to land inside
    the 60s result-cache window.

    A group larger than *size* becomes its own oversized batch on purpose: those
    rows collapse onto one scan, so the real concurrency cost is one job, not
    len(group).
    """
    grouped = defaultdict(list)
    for row in rows:
        grouped[(str(row["item_id"]), str(row["store_id"]))].append(row)

    batch: list = []
    for group in grouped.values():
        if batch and len(batch) + len(group) > size:
            yield batch
            batch = []
        batch.extend(group)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch

AUTO_DEALS_INTERVAL_MINS = max(15, int(os.getenv("AUTO_DEALS_INTERVAL_MINS", "60")))
AUTO_DEALS_STORE_PAUSE_SECS = max(0, int(os.getenv("AUTO_DEALS_STORE_PAUSE_SECS", "45")))
AUTO_DEALS_SCAN_TIMEOUT_SECS = max(300, int(os.getenv("AUTO_DEALS_SCAN_TIMEOUT_SECS", "1800")))
AUTO_DEALS_BROWSERS = max(1, int(os.getenv("AUTO_DEALS_BROWSERS", "2")))


def _auto_deals_store_rotation(count: int) -> list:
    """
    Stores to sweep this cycle, spread across states.

    Spread is the point. Ten adjacent stores would make a regional markdown
    look national, which is the one way this feature can produce confidently
    wrong leads. Rotating by cycle means coverage broadens over days without
    any one address carrying the whole catalogue every night.
    """
    states = get_stores_by_state() or {}
    by_state = [(st, lst) for st, lst in sorted(states.items()) if lst]
    if not by_state:
        return []

    # A stable per-cycle offset: the same stores all cycle, different stores
    # next cycle, without needing to persist a cursor.
    seed = abs(hash(auto_deals._cycle_id()))
    picked, si = [], 0
    while len(picked) < count and si < count * 8:
        state, lst = by_state[(seed + si) % len(by_state)]
        store = lst[(seed // max(1, len(by_state)) + si) % len(lst)]
        sid = str(store.get("storeId") or "").strip()
        if sid and sid not in picked:
            picked.append(sid)
        si += 1
    return picked


async def _auto_deals_scan_store(store_id: str) -> bool:
    """Scan one store for the lead pool. Returns whether it produced evidence."""
    script_dir = BASE_DIR if BASE_DIR else os.path.dirname(os.path.abspath(__file__))
    # Sweeps use the curated durable-goods list, not the full catalogue. Two
    # reasons: a 90%-off drain plug is a real clearance but not worth scanning
    # thirty stores to find, and at 171 of 757 params a sweep costs about a
    # quarter of a full scan -- which is what makes sweeping enough stores for
    # a multi-store signal affordable at all. Small items still reach the feed,
    # via the /getdeals scans users run themselves.
    navparams_path = os.getenv("AUTO_DEALS_NAVPARAMS", "").strip()
    if not navparams_path:
        curated = os.path.join(script_dir, "nav_params.autodeals.txt")
        pruned = os.path.join(script_dir, "nav_params.pruned.txt")
        navparams_path = curated if os.path.exists(curated) else (
            pruned if os.path.exists(pruned) else os.path.join(script_dir, "nav_params.txt")
        )

    uid = f"autodeals-{store_id}"
    out = os.path.join(script_dir, f"{uid}.stockcheck.{store_id}.jsonl")
    sig = os.path.join(script_dir, f"{uid}.signals.{store_id}.jsonl")

    scanner_python = os.getenv("SCANNER_PYTHON", "").strip() or sys.executable
    cmd = [
        scanner_python, os.path.join(script_dir, "stockcheck.py"),
        "--store-id", store_id,
        "--user-id", uid,
        "--navparams", navparams_path,
        "--no-proxy", "--no-jitter",
        "--browser", "--multi-browser", str(AUTO_DEALS_BROWSERS),
    ]
    try:
        result = await _scan_scheduler.submit(
            cmd=cmd,
            timeout=AUTO_DEALS_SCAN_TIMEOUT_SECS,
            priority="background",   # never ahead of a user waiting on a scan
            user_id="auto-deals",
            cwd=script_dir,
            requested_browsers=AUTO_DEALS_BROWSERS,
            allow_partial_browsers=True,
            output_paths=[out, sig],
        )
    except TimeoutError:
        logging.warning("auto_deals: no scanner capacity for store %s this cycle", store_id)
        return False

    rc_raw = result.get("returncode", -1)
    rc = int(rc_raw) if rc_raw is not None else -1
    if rc != 0:
        logging.warning("auto_deals: store %s scan returned %s; not recorded", store_id, rc)
        cleanup_runtime_artifacts([out, sig])
        return False

    observed = auto_deals.clearance_items_from_scan(out)
    if observed:
        _lead_store.record_scan(store_id, observed)
    cleanup_runtime_artifacts([out, sig])
    return bool(observed)


def _fmt_money(v) -> str:
    try:
        return f"${float(v):,.2f}"
    except (TypeError, ValueError):
        return "?"


def _fmt_money_range(pair, single) -> str:
    """
    A range when stores disagree, a single figure when they do not.

    Stores price the same corporate markdown differently, and collapsing that to
    one number would present one store's shelf as everyone's.
    """
    if pair and pair[0] is not None and pair[1] is not None and pair[0] != pair[1]:
        return f"{_fmt_money(pair[0])} – {_fmt_money(pair[1])}"
    return _fmt_money(pair[0] if pair else single)


def _fmt_pct_range(pair, single) -> str:
    if pair and pair[0] is not None and pair[1] is not None and pair[0] != pair[1]:
        return f"{int(pair[0])}% – {int(pair[1])}% off"
    return f"{int(single)}% off"


async def _post_auto_deal(lead: dict) -> None:
    """
    Publish one lead.

    The store count is deliberately absent. We know the item was marked down at
    several of the stores we happened to scan, which is not the same as knowing
    how many of the ~2,000 stores carry it -- printing a count would state a
    census we never took. The button answers the question that actually matters
    to a reader ("is it at MY store?") by scanning their own ZIP.
    """
    channels = auto_deals.channel_for(lead["percent_off"], THRESHOLDS)
    if not channels:
        return

    title = lead.get("label") or f"Item {lead['item_id']}"
    if lead.get("brand"):
        title = f"{lead['brand']} — {title}"

    url = lead.get("url") or ""
    if url.startswith("/"):
        url = "https://www.homedepot.com" + url

    embed = discord.Embed(
        title=title[:250],
        url=url or None,
        color=discord.Color.gold(),
    )
    embed.add_field(
        name="Clearance",
        value=_fmt_money_range(lead.get("value_range"), lead.get("value")),
        inline=True,
    )
    embed.add_field(
        name="Original",
        value=_fmt_money_range(lead.get("original_range"), lead.get("original")),
        inline=True,
    )
    embed.add_field(
        name="Discount",
        value=_fmt_pct_range(lead.get("percent_range"), lead["percent_off"]),
        inline=True,
    )
    embed.add_field(name="Item ID", value=f"`{lead['item_id']}`", inline=True)
    if url:
        embed.add_field(name="Home Depot", value=f"[View item]({url})", inline=True)
    if lead.get("image"):
        embed.set_image(url=lead["image"])
    embed.set_footer(text="Seen at multiple stores — check yours with the button below.")

    # Reuses the existing check-stock flow: it already resolves the user's saved
    # ZIP, scans the stores near it and DMs the result.
    view = CheckStockButtonView(sku=str(lead["item_id"]))

    for cid in channels:
        try:
            ch = bot.get_channel(int(cid))
            if ch is None:
                continue
            await ch.send(embed=embed, view=view)
        except Exception:
            logging.exception("auto_deals: failed posting lead %s to channel %s", lead["key"], cid)


@tasks.loop(minutes=AUTO_DEALS_INTERVAL_MINS, reconnect=True)
async def auto_deals_loop():
    """
    Sweep a spread of stores and report items marked down at several of them.

    Runs at background priority so a user waiting on /getdeals is never queued
    behind it, and one store at a time with a pause: the sweep is the only part
    of the bot that generates load nobody asked for, so it is also the part
    most able to cook the address everything else depends on.
    """
    if not auto_deals.ENABLED:
        return
    try:
        rotation = _auto_deals_store_rotation(auto_deals.STORES_PER_CYCLE)
        already = set(_lead_store.observations())
        todo = [s for s in rotation if s not in already]
        logging.info(
            "auto_deals: cycle has %d store(s) recorded; sweeping %d more",
            len(already), len(todo),
        )

        for store_id in todo:
            await _auto_deals_scan_store(store_id)
            if AUTO_DEALS_STORE_PAUSE_SECS:
                await asyncio.sleep(AUTO_DEALS_STORE_PAUSE_SECS)

        observations = _lead_store.observations()
        if len(observations) < auto_deals.MIN_STORES:
            logging.info(
                "auto_deals: only %d store(s) this cycle; need %d before anything "
                "can be called multi-store",
                len(observations), auto_deals.MIN_STORES,
            )
            return

        leads = auto_deals.find_leads(observations)
        fresh = [x for x in leads if _lead_store.should_post(x["item_id"], x["percent_off"])]
        logging.info(
            "auto_deals: %d store(s) in window, %d lead(s), %d worth posting",
            len(observations), len(leads), len(fresh),
        )
        for lead in fresh:
            await _post_auto_deal(lead)
        if fresh:
            _lead_store.mark_posted(fresh)
    except Exception:
        logging.exception("auto_deals: cycle failed")


@tasks.loop(minutes=10, reconnect=True)
async def monitor_watchlist():
    """
    Monitor all watchlist items through API scanner requests by default.
    The legacy browser batch path remains available behind WATCHLIST_FORCE_BROWSER.
    """
    try:
        jitter_delay = 0.0
        # Add a small random delay (0..WATCH_POLL_JITTER_SECS) so polling is ~10–15 min
        # and we don't hammer proxies at an exact fixed cadence.
        if WATCH_POLL_JITTER_SECS:
            jitter_delay = random.uniform(0, float(WATCH_POLL_JITTER_SECS))
        logging.info("⏱️ monitor_watchlist: tick starting (jitter=%.1fs)", jitter_delay)
        _update_watchlist_health(
            "tick_starting",
            supervision_enabled=True,
            last_tick_started_monotonic=time.monotonic(),
            last_tick_jitter_secs=round(jitter_delay, 1),
            last_error=None,
        )
        if jitter_delay:
            await asyncio.sleep(jitter_delay)

        # Ensure store cache is loaded (needed for nicer embeds)
        if not STORE_META_BY_ID:
            _load_store_cache()

        # 1) fetch everything from watchlist
        conn = get_db()
        rows = conn.execute("""
          SELECT user_id, item_id, store_id,
                 original_price, clearance_price,
                 in_store_stock,
                 brand_name, product_label, item_url, image_url, upc, store_zip_code
            FROM watchlist
        """).fetchall()
        conn.close()

        total = len(rows)
        if total == 0:
            _update_watchlist_health(
                "tick_completed",
                last_tick_completed_monotonic=time.monotonic(),
                last_tick_watch_entries=0,
                last_tick_unique_queries=0,
                last_error=None,
            )
            logging.info("✅ monitor_watchlist: no items to monitor")
            return

        async def _prime_watchlist_direct_cookie_cache(reason: str) -> bool:
            try:
                from hd_cookie_fetcher import fetch_fresh_cookies
            except ImportError:
                logging.warning(
                    "⚠️ monitor_watchlist: cannot pre-refresh cookie cache before direct fallback (%s): hd_cookie_fetcher unavailable",
                    reason,
                )
                return False

            try:
                logging.info(
                    "⏱️ monitor_watchlist: refreshing Home Depot cookie cache before direct fallback (%s)",
                    reason,
                )
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(
                    None,
                    lambda: fetch_fresh_cookies(headless=True, force_refresh=True),
                )
                logging.info("⏱️ monitor_watchlist: refreshed Home Depot cookie cache for direct fallback")
                return True
            except Exception:
                logging.exception(
                    "monitor_watchlist: failed refreshing cookie cache before direct fallback (%s)",
                    reason,
                )
                return False

        async def run_per_item_fallback(reason: str, target_rows=None, *, prefer_direct: bool | None = True) -> None:
            selected_rows = rows if target_rows is None else list(target_rows)
            if not selected_rows:
                return
            if prefer_direct is None:
                prefer_direct = any(
                    marker in reason.lower()
                    for marker in (
                        "0 successful results",
                        "no product data",
                    )
                )
            log_per_item = logging.info if reason.startswith("API-first") else logging.warning
            log_per_item(
                "⏱️ monitor_watchlist: %s Running per-item API scans for %s watch entries (concurrency=%s).",
                reason,
                len(selected_rows),
                WATCH_FALLBACK_CONCURRENCY,
            )
            refresh_direct_cookie = (
                os.getenv("WATCHLIST_DIRECT_REFRESH_COOKIES", "0").strip().lower()
                in {"1", "true", "yes", "on"}
            )
            if prefer_direct and refresh_direct_cookie:
                await _prime_watchlist_direct_cookie_cache(reason)
            width = WATCH_FALLBACK_CONCURRENCY if prefer_direct else WATCH_BROWSER_CONCURRENCY
            for batch in _watchlist_batches(selected_rows, width):
                await asyncio.gather(
                    *[_process_watchlist_row(row, prefer_direct=prefer_direct) for row in batch],
                    return_exceptions=True,
                )
            logging.info("✅ monitor_watchlist: per-item API pass completed")

        # 2) Build list of unique (item_id, store_id, zip_code) tuples for API calls
        # Use store_zip_code from DB, or look up from STORE_META_BY_ID
        item_store_zip_list = []
        for row in rows:
            item_id = str(row["item_id"])
            store_id = str(row["store_id"])
            zip_code = row.get("store_zip_code") if hasattr(row, "get") else row["store_zip_code"]
            if not zip_code:
                # Fallback to store metadata
                store_meta = STORE_META_BY_ID.get(store_id, {})
                zip_code = store_meta.get("zipCode", "00000")
            item_store_zip_list.append((item_id, store_id, zip_code or "00000"))

        # Deduplicate - same item+store only needs one API call
        unique_queries = list(set(item_store_zip_list))
        _update_watchlist_health(
            "tick_running",
            last_tick_watch_entries=total,
            last_tick_unique_queries=len(unique_queries),
        )
        logging.info(f"⏱️ monitor_watchlist: {total} watch entries, {len(unique_queries)} unique item-store pairs")
        rows_by_query_key = defaultdict(list)
        for row in rows:
            rows_by_query_key[(str(row["item_id"]), str(row["store_id"]))].append(row)

        watchlist_force_browser = (
            os.getenv("WATCHLIST_FORCE_BROWSER", "0").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        if not watchlist_force_browser:
            # This tick used to report success unconditionally. When the API
            # transport is refused -- the same transport /getdeals found to be
            # refused under sustained use -- every entry fails, nothing is
            # checked, and the loop still logged a completed tick with no
            # error. The feature that exists to tell users about price drops
            # went silently dead for as long as the block lasted, while
            # re-running against the blocked endpoint every ten minutes and
            # keeping the address hot.
            api_ok = _transport_health.should_try_api("watchlist")
            resolved = 0
            blocked = True

            if api_ok:
                before = _watch_failed_count()
                await run_per_item_fallback(
                    "API-first watchlist monitor.",
                    rows,
                    prefer_direct=True,
                )
                failed = max(0, _watch_failed_count() - before)
                resolved = max(0, total - failed)
                blocked = bool(rows) and resolved == 0
                _transport_health.record("watchlist", blocked=blocked)
            else:
                logging.info(
                    "monitor_watchlist: API transport is %s; going straight to browser mode",
                    _transport_health.status("watchlist"),
                )

            if blocked:
                # Retry through the browser rather than leaving every watcher
                # unchecked for another ten minutes.
                before = _watch_failed_count()
                await run_per_item_fallback(
                    "API transport refused; retrying watchlist in browser mode.",
                    rows,
                    prefer_direct=False,
                )
                failed = max(0, _watch_failed_count() - before)
                resolved = max(0, total - failed)

            if rows and resolved == 0:
                logging.error(
                    "❌ monitor_watchlist: tick checked 0 of %s watch entries; "
                    "watchers were not notified of anything this cycle",
                    total,
                )
                _update_watchlist_health(
                    "tick_failed",
                    last_tick_completed_monotonic=time.monotonic(),
                    last_tick_watch_entries=total,
                    last_tick_unique_queries=len(unique_queries),
                    last_error="no watch entries could be checked (transport refused)",
                )
                return

            logging.info(
                "✅ monitor_watchlist: tick completed (checked %s of %s watch entries across %s unique queries)",
                resolved,
                total,
                len(unique_queries),
            )
            _update_watchlist_health(
                "tick_completed",
                last_tick_completed_monotonic=time.monotonic(),
                last_tick_watch_entries=total,
                last_tick_unique_queries=len(unique_queries),
                last_tick_resolved=resolved,
                last_error=None,
            )
            return

        # 3) Fetch all unique queries in one browser session
        results_map = {}  # (item_id, store_id) -> API result
        _inc("scans_started", len(unique_queries))

        # Import the batch function
        try:
            from hd_browser_api import fetch_multiple_items_batch
        except ImportError as e:
            logging.error(f"Failed to import fetch_multiple_items_batch: {e}")
            return

        # Load proxies for browser session (normalized to URL format).
        proxies = _load_watch_proxies()
        logging.info(
            "⏱️ monitor_watchlist: browser mode headless=%s, proxies_loaded=%s",
            WATCH_BATCH_HEADLESS,
            len(proxies),
        )

        direct_preference = _get_watch_direct_preference()
        proxy_candidates = list(proxies[:WATCH_BATCH_PROXY_ATTEMPTS]) if proxies else []
        if direct_preference:
            direct_reason = str(direct_preference.get("reason") or "recent proxy batch failures")
            proxy_candidates = [None] + proxy_candidates
            logging.info(
                "⏱️ monitor_watchlist: direct mode prioritized first for this tick (%s)",
                direct_reason[:160],
            )
        elif not proxy_candidates:
            proxy_candidates = [None]
        if proxy_candidates and proxy_candidates[0] is not None and WATCH_BATCH_TRY_DIRECT_AFTER_PROXY_FAILURE:
            proxy_candidates.append(None)
        pending_queries = list(unique_queries)
        success_count = 0
        consecutive_no_data_proxy_failures = 0
        consecutive_transient_proxy_failures = 0
        force_direct_next_attempt = False

        for attempt_idx, proxy in enumerate(proxy_candidates, start=1):
            if not pending_queries:
                break
            if force_direct_next_attempt:
                proxy = None
                force_direct_next_attempt = False
            attempt_no, attempt_total = _watch_batch_attempt_label(attempt_idx, len(proxy_candidates))

            logging.info(
                "⏱️ monitor_watchlist: batch attempt %s/%s for %s pending item-store pairs via proxy=%s",
                attempt_no,
                attempt_total,
                len(pending_queries),
                _describe_proxy(proxy),
            )

            def run_batch_sync(batch_queries, batch_proxy):
                results = []
                for result in fetch_multiple_items_batch(
                    item_store_zip_list=batch_queries,
                    headless=WATCH_BATCH_HEADLESS,
                    minimized=True,
                    batch_size=20,  # 20 parallel requests per JS batch (same browser)
                    delay_between_batches=0.3,
                    proxy=batch_proxy,
                ):
                    results.append(result)
                return results

            batch_lease = None
            try:
                batch_lease = await _capacity_manager.acquire(
                    user_id="watchlist-batch",
                    requested_slots=WATCH_BATCH_BROWSER_SLOTS,
                    timeout_secs=90.0,
                    allow_partial=False,
                )
                loop = asyncio.get_running_loop()
                batch_results = await loop.run_in_executor(None, run_batch_sync, list(pending_queries), proxy)
            except TimeoutError as e:
                logging.warning("⚠️ monitor_watchlist: batch mode could not acquire browser capacity: %s", e)
                await run_per_item_fallback("single-browser batch could not acquire browser capacity.")
                return
            except Exception as e:
                if _is_transient_watch_batch_error(e):
                    _mark_watch_proxy_unhealthy(proxy, str(e))
                    logging.warning(
                        "⚠️ monitor_watchlist: transient batch failure via proxy=%s on attempt %s/%s; retrying with next proxy: %s",
                        _describe_proxy(proxy),
                        attempt_no,
                        attempt_total,
                        e,
                    )
                else:
                    logging.exception(f"🔥 monitor_watchlist: single-browser batch failed: {e}")
                if attempt_idx == len(proxy_candidates):
                    await run_per_item_fallback("single-browser batch failed unexpectedly.")
                    return
                continue
            finally:
                if batch_lease:
                    _capacity_manager.release(batch_lease)

            attempt_successes = 0
            for result in batch_results:
                key = (result.get("item_id"), result.get("store_id"))
                if result and result.get("success"):
                    results_map[key] = result
                    attempt_successes += 1

            if attempt_successes == 0:
                error_summary = _summarize_watch_batch_errors(batch_results)
                _mark_watch_proxy_unhealthy(proxy, error_summary)
                logging.warning(
                    "⚠️ monitor_watchlist: batch attempt %s/%s returned 0 successes via proxy=%s (%s)",
                    attempt_no,
                    attempt_total,
                    _describe_proxy(proxy),
                    error_summary,
                )
                is_no_data_failure = "no product data" in error_summary.lower()
                is_transient_proxy_failure = _is_transient_watch_batch_message(error_summary)
                is_immediate_direct_failure = _is_immediate_direct_watch_batch_message(error_summary)
                if proxy and is_no_data_failure:
                    consecutive_no_data_proxy_failures += 1
                else:
                    consecutive_no_data_proxy_failures = 0
                if proxy and is_transient_proxy_failure:
                    consecutive_transient_proxy_failures += 1
                else:
                    consecutive_transient_proxy_failures = 0

                direct_attempts_remaining = any(candidate is None for candidate in proxy_candidates[attempt_idx:])
                if proxy and direct_attempts_remaining:
                    should_force_direct = False
                    direct_reason = None
                    if is_immediate_direct_failure:
                        should_force_direct = True
                        direct_reason = "proxy connectivity failed for the full batch"
                    elif (
                        is_no_data_failure
                        and consecutive_no_data_proxy_failures
                        >= WATCH_BATCH_MAX_CONSECUTIVE_NO_DATA_PROXY_FAILURES_BEFORE_DIRECT
                    ):
                        should_force_direct = True
                        direct_reason = (
                            f"{consecutive_no_data_proxy_failures} consecutive full-batch no-data proxy failures"
                        )
                    elif (
                        is_transient_proxy_failure
                        and consecutive_transient_proxy_failures
                        >= WATCH_BATCH_MAX_CONSECUTIVE_TRANSIENT_PROXY_FAILURES_BEFORE_DIRECT
                    ):
                        should_force_direct = True
                        direct_reason = (
                            f"{consecutive_transient_proxy_failures} consecutive full-batch transient proxy failures"
                        )

                    if should_force_direct:
                        _set_watch_direct_preference(direct_reason or error_summary)
                        logging.warning(
                            "⚠️ monitor_watchlist: %s; skipping remaining proxy attempts and moving to direct mode",
                            direct_reason,
                        )
                        proxy_candidates = proxy_candidates[:attempt_idx] + [None]
                        force_direct_next_attempt = True
                if attempt_idx == len(proxy_candidates) and not results_map:
                    await run_per_item_fallback("single-browser batch returned 0 successful results across all proxy attempts.")
                    return
                continue

            failed_batch_results = [result for result in batch_results if not (result and result.get("success"))]
            consecutive_no_data_proxy_failures = 0
            consecutive_transient_proxy_failures = 0
            if proxy:
                _clear_watch_direct_preference()
            if proxy and failed_batch_results:
                transient_failed_results = [
                    result
                    for result in failed_batch_results
                    if _is_transient_watch_batch_message(str(result.get("error") or ""))
                ]
                if transient_failed_results:
                    error_summary = _summarize_watch_batch_errors(transient_failed_results)
                    _mark_watch_proxy_unhealthy(proxy, error_summary)
                    logging.warning(
                        "⚠️ monitor_watchlist: batch attempt %s/%s only partially succeeded via proxy=%s; cooling it down after %s/%s transient failures (%s)",
                        attempt_no,
                        attempt_total,
                        _describe_proxy(proxy),
                        len(transient_failed_results),
                        len(batch_results),
                        error_summary,
                    )
            elif proxy:
                _mark_watch_proxy_healthy(proxy)

            success_count = sum(1 for r in results_map.values() if r and r.get("success"))
            pending_queries = [
                query for query in pending_queries
                if (query[0], query[1]) not in results_map
            ]
            logging.info(
                "⏱️ monitor_watchlist: batch attempt %s/%s succeeded for %s item-store pairs; %s remain",
                attempt_no,
                attempt_total,
                attempt_successes,
                len(pending_queries),
            )

        if success_count == 0 and unique_queries:
            await run_per_item_fallback("single-browser batch returned 0 successful results.")
            return

        if pending_queries:
            pending_keys = {(item_id, store_id) for item_id, store_id, _ in pending_queries}
            fallback_rows = []
            for key in pending_keys:
                fallback_rows.extend(rows_by_query_key.get(key, []))
            await run_per_item_fallback(
                "single-browser batch left some item-store pairs unresolved after proxy retries.",
                fallback_rows,
            )

        # 4) Process each watchlist row using the fetched results
        logging.info("⏱️ monitor_watchlist: processing %s API results (%s successes)", len(results_map), success_count)

        for batch in _chunked(rows, 50):
            await asyncio.gather(
                *[_process_watchlist_row_with_data(row, results_map) for row in batch],
                return_exceptions=True
            )

        logging.info(f"✅ monitor_watchlist: tick completed (processed {len(unique_queries)} unique queries for {total} watch entries)")
        _update_watchlist_health(
            "tick_completed",
            last_tick_completed_monotonic=time.monotonic(),
            last_tick_watch_entries=total,
            last_tick_unique_queries=len(unique_queries),
            last_error=None,
        )
    except Exception:
        _update_watchlist_health(
            "tick_crashed",
            supervision_enabled=True,
            last_error="monitor_watchlist tick crashed",
        )
        logging.exception("🔥 monitor_watchlist: tick crashed; will continue next cycle")


# Ensure monitor_watchlist waits for bot ready before starting
@monitor_watchlist.before_loop
async def _before_monitor_watchlist():
    await bot.wait_until_ready()
    _update_watchlist_health("waiting_for_first_tick", supervision_enabled=True, last_error=None)
    logging.info("🟢 monitor_watchlist: bot is ready; loop will start")


class OutOfStockDecisionView(View):
    """Buttons that let a user remove/keep an item when it hits 0 stock."""

    def __init__(self, user_id: str, item_id: str, store_id: str):
        super().__init__(timeout=None)
        self.add_item(
            Button(
                label="Remove from watchlist",
                style=ButtonStyle.danger,
                custom_id=f"watch:oos_remove:{user_id}:{item_id}:{store_id}",
            )
        )
        self.add_item(
            Button(
                label="Keep watching",
                style=ButtonStyle.secondary,
                custom_id=f"watch:oos_keep:{user_id}:{item_id}:{store_id}",
            )
        )


async def _process_watchlist_row_with_data(row, results_map: dict):
    """
    Process a watchlist row using pre-fetched API results from batch browser session.
    This is the efficient version that doesn't spawn a separate browser per item.
    """
    user_id  = str(row["user_id"])
    item_id  = str(row["item_id"])
    store_id = str(row["store_id"])

    # Look up the API result for this item-store pair
    key = (item_id, store_id)
    api_result = results_map.get(key)

    if not api_result or not api_result.get("success"):
        # No data or failed - skip this cycle
        return

    old_val = row["original_price"]
    old_clr = row["clearance_price"]

    def _to_int(v):
        try:
            if v is None:
                return None
            return int(float(v))
        except Exception:
            return None

    old_stock = _to_int(row.get("in_store_stock") if hasattr(row, "get") else row["in_store_stock"])

    # Fallback values from DB for embeds
    row_brand = row.get("brand_name") if hasattr(row, "get") else row["brand_name"]
    row_label = row.get("product_label") if hasattr(row, "get") else row["product_label"]
    row_item_url = row.get("item_url") if hasattr(row, "get") else row["item_url"]
    row_image_url = row.get("image_url") if hasattr(row, "get") else row["image_url"]
    row_upc = row.get("upc") if hasattr(row, "get") else row["upc"]

    # Extract data from API result
    product = api_result.get("product", {})
    mpi = api_result.get("mpi", {})

    # Build data dict similar to what itemsearch would return
    data = {}

    # From product data
    identifiers = product.get("identifiers", {})
    data["itemId"] = product.get("itemId", item_id)
    data["brandName"] = identifiers.get("brandName")
    data["productLabel"] = identifiers.get("productLabel")
    data["upc"] = identifiers.get("upc")
    data["itemUrl"] = f"https://www.homedepot.com{identifiers.get('canonicalUrl', '')}" if identifiers.get('canonicalUrl') else None

    # Image
    media = product.get("media", {})
    images = media.get("images", [])
    if images:
        data["imageUrl"] = images[0].get("url")

    # Pricing from product
    pricing = product.get("pricing", {})
    data["value"] = pricing.get("value")
    if pricing.get("clearance"):
        data["clearanceValue"] = pricing["clearance"].get("value")
    else:
        data["clearanceValue"] = None

    # Stock from MPI
    data["inStoreStock"] = mpi.get("stock", 0)

    # Pricing from MPI (may override product pricing)
    if mpi.get("value") is not None:
        data["value"] = mpi["value"]
    if mpi.get("dollarOff") is not None:
        data["dollarOff"] = mpi["dollarOff"]
    if mpi.get("percentageOff") is not None:
        data["percentageOff"] = mpi["percentageOff"]

    # Parse new stock and prices
    new_stock = _to_int(data.get("inStoreStock"))
    if new_stock is None:
        new_stock = 0

    p_old_val = _parse_price(old_val)
    p_new_val = _parse_price(data.get("value"))
    p_old_clr = _parse_price(old_clr)
    p_new_clr = _parse_price(data.get("clearanceValue"))

    # Price drops
    price_drops = []
    if p_new_val is not None and p_old_val is not None and p_new_val < p_old_val:
        price_drops.append(("Original Price", p_old_val, p_new_val))
    if p_new_clr is not None and p_old_clr is not None and p_new_clr < p_old_clr:
        price_drops.append(("Clearance Price", p_old_clr, p_new_clr))

    # Stock change detection
    stock_changed = (old_stock is not None and new_stock != old_stock)
    stock_up = (stock_changed and old_stock is not None and new_stock > old_stock)
    back_in_stock = (old_stock is not None and old_stock <= 0 and new_stock > 0)
    just_went_oos = (new_stock <= 0 and (old_stock is None or old_stock > 0))
    stock_change_nonzero = (stock_changed and new_stock > 0)

    # Update baseline values
    new_val_store = data.get("value")
    new_clr_store = data.get("clearanceValue")
    if _parse_price(new_val_store) is None:
        new_val_store = old_val
    if _parse_price(new_clr_store) is None:
        new_clr_store = old_clr

    should_notify = just_went_oos or bool(price_drops) or stock_change_nonzero

    # Build embed with store + item context
    brand_name = data.get("brandName") or row_brand or "Unknown Brand"
    product_label = data.get("productLabel") or row_label or "Unknown Product"
    image_url = _normalize_image_url(data.get("imageUrl")) or _normalize_image_url(row_image_url)
    item_url = data.get("itemUrl") or row_item_url or f"https://www.homedepot.com/p/{item_id}?store={store_id}"
    upc = data.get("upc") or row_upc or "N/A"

    store_meta = STORE_META_BY_ID.get(str(store_id), {})
    store_name = store_meta.get("Name") or "Unknown Store"
    store_address = store_meta.get("Address") or ""
    store_phone = store_meta.get("Phone") or "N/A"

    now_et = datetime.now(ZoneInfo("America/New_York"))

    # 1) Out of stock → ask user whether to remove
    if just_went_oos:
        embed = discord.Embed(
            title="❌ Out of Stock Alert",
            url=item_url,
            color=discord.Color.red(),
            timestamp=now_et,
        )
        embed.description = (
            f"**{brand_name} – {product_label}**\n\n"
            f"**{store_id} – {store_name}**\n"
            f"{store_address}\n"
            f"**Phone:** {store_phone}\n\n"
            "⚠️ **Stock is now 0. Do you want to remove this store from your watchlist?**"
        )
        embed.set_footer(text="Clearance Scout")
        if image_url:
            embed.set_image(url=image_url)
        embed.add_field(
            name="🔍 Item Identifiers",
            value=f"**Item ID:** `{item_id}`\n**UPC:** `{upc}`",
            inline=False,
        )
        view = OutOfStockDecisionView(user_id, item_id, store_id)

        sent_ok, send_exc, transient_failure = await _send_watchlist_dm(user_id, embed, view=view)
        if not sent_ok:
            logging.exception(
                "Failed to send out-of-stock prompt for %s/%s/%s",
                user_id,
                item_id,
                store_id,
                exc_info=send_exc,
            )
            if transient_failure:
                return
        should_notify = sent_ok

    # 2) Price drop / stock change (non-zero) → notify
    embed = discord.Embed(
        title="Watchlist Update",
        url=item_url,
        color=discord.Color.orange(),
        timestamp=now_et,
    )
    embed.description = (
        f"**{brand_name} – {product_label}**\n\n"
        f"**{store_id} – {store_name}**\n{store_address}"
    )
    embed.set_footer(text="Clearance Scout")
    if image_url:
        embed.set_image(url=image_url)

    if stock_change_nonzero:
        if back_in_stock:
            name = "Back in Stock"
        elif stock_up:
            name = "📈 Stock Increased"
        else:
            name = "📉 Stock Decreased"
        embed.add_field(name=name, value=f"{old_stock} → {new_stock}", inline=False)

    for label, old_p, new_p in price_drops:
        embed.add_field(name=f"💰 {label} Drop", value=f"${old_p:.2f} → ${new_p:.2f}", inline=False)

    embed.add_field(
        name="🔍 Item Identifiers",
        value=f"**Item ID:** `{item_id}`\n**UPC:** `{upc}`",
        inline=False,
    )

    if should_notify and not just_went_oos:
        sent_ok, send_exc, transient_failure = await _send_watchlist_dm(user_id, embed)
        if not sent_ok:
            logging.exception(
                "Failed to send watchlist update for %s/%s/%s",
                user_id,
                item_id,
                store_id,
                exc_info=send_exc,
            )
            if transient_failure:
                return
        should_notify = sent_ok

    try:
        db = get_db()
        if should_notify:
            db.execute(
                """
                UPDATE watchlist
                   SET original_price  = ?,
                       clearance_price = ?,
                       in_store_stock  = ?,
                       last_notified   = ?
                 WHERE user_id=? AND item_id=? AND store_id=?
                """,
                (new_val_store, new_clr_store, new_stock, now_et.isoformat(), user_id, item_id, store_id),
            )
        else:
            db.execute(
                """
                UPDATE watchlist
                   SET original_price  = ?,
                       clearance_price = ?,
                       in_store_stock  = ?
                 WHERE user_id=? AND item_id=? AND store_id=?
                """,
                (new_val_store, new_clr_store, new_stock, user_id, item_id, store_id),
            )
        db.commit()
    except Exception:
        logging.exception("Failed to update watchlist baseline for %s/%s/%s", user_id, item_id, store_id)
    finally:
        try:
            db.close()
        except Exception:
            pass


async def _process_watchlist_row(row, *, prefer_direct: bool = False):
    user_id  = str(row["user_id"])
    item_id  = str(row["item_id"])
    store_id = str(row["store_id"])

    old_val = row["original_price"]
    old_clr = row["clearance_price"]

    # Previous stock from DB (needed to detect stock drops / 0-stock transitions)
    def _to_int(v):
        try:
            if v is None:
                return None
            return int(float(v))
        except Exception:
            return None

    old_stock = _to_int(row.get("in_store_stock") if hasattr(row, "get") else row["in_store_stock"])

    # Prefer fresh values from scan, but keep DB values as fallback for nicer embeds
    row_brand = row.get("brand_name") if hasattr(row, "get") else row["brand_name"]
    row_label = row.get("product_label") if hasattr(row, "get") else row["product_label"]
    row_item_url = row.get("item_url") if hasattr(row, "get") else row["item_url"]
    row_image_url = row.get("image_url") if hasattr(row, "get") else row["image_url"]
    row_upc = row.get("upc") if hasattr(row, "get") else row["upc"]

    # Run the scanner for this store
    unique_id = f"{user_id}-{item_id}-{store_id}"
    output_file = make_runtime_file_path(
        prefix=f"clearance_items_{unique_id}",
        suffix=".jsonl",
        namespace="iteminfo",
    )
    cmd = [
        sys.executable, ITEMSEARCH_SCRIPT,
        "--item", item_id,
        "--storeid", store_id,
        "--user-id", unique_id,
        "--out", output_file,
    ]
    if prefer_direct:
        logging.info(
            "⏱️ monitor_watchlist: using direct API scanner for %s/%s",
            item_id,
            store_id,
        )
    else:
        cmd.extend([
            "--browser",
            "--multi-browser", str(WATCH_MONITOR_DESIRED_BROWSERS),
        ])

    _inc("scans_started")
    _, stderr = await run_scanner(
        cmd,
        priority="background",
        user_id=user_id,
        cwd=BASE_DIR,
        requested_browsers=0 if prefer_direct else WATCH_MONITOR_DESIRED_BROWSERS,
    )

    file_state = _classify_scanner_output_file(output_file)
    if file_state == "missing":
        if stderr:
            logging.warning("[WATCHLIST] itemsearch stderr before JSONL timeout for %s/%s: %s", item_id, store_id, stderr[:1200])
        _inc("scans_failed")
        _inc("jsonl_timeouts")
        return
    if file_state == "empty":
        if stderr:
            logging.warning("[WATCHLIST] itemsearch completed with no JSONL rows for %s/%s: %s", item_id, store_id, stderr[:1200])
        _inc("scans_failed")
        cleanup_runtime_artifacts([output_file])
        return

    # Parse result (and always clean up the temp file)
    data = None
    try:
        data = tail_last_json(output_file)
    except Exception:
        data = None
    finally:
        try:
            os.remove(output_file)
        except Exception:
            pass

    if not data:
        if stderr:
            logging.warning("[WATCHLIST] itemsearch stderr before empty JSONL parse for %s/%s: %s", item_id, store_id, stderr[:1200])
        _inc("scans_failed")
        return
    if data.get("itemId") == "N/A":
        # Scanner returned an error payload; skip and retry next cycle.
        if stderr:
            logging.warning("[WATCHLIST] itemsearch stderr before error payload for %s/%s: %s", item_id, store_id, stderr[:1200])
        _inc("scans_failed")
        return

    # Parse new stock and prices
    new_stock = _to_int(data.get("inStoreStock"))
    if new_stock is None:
        new_stock = 0

    p_old_val = _parse_price(old_val)
    p_new_val = _parse_price(data.get("value"))
    p_old_clr = _parse_price(old_clr)
    p_new_clr = _parse_price(data.get("clearanceValue"))

    # (label, old_price, new_price)
    price_drops = []
    if p_new_val is not None and p_old_val is not None and p_new_val < p_old_val:
        price_drops.append(("Original Price", p_old_val, p_new_val))
    if p_new_clr is not None and p_old_clr is not None and p_new_clr < p_old_clr:
        price_drops.append(("Clearance Price", p_old_clr, p_new_clr))

    # Stock change detection
    # - We notify on any stock change (up or down) when stock stays > 0.
    # - We separately handle the transition to 0 (just_went_oos) with a remove/keep prompt.
    stock_changed = (old_stock is not None and new_stock != old_stock)
    stock_up = (stock_changed and old_stock is not None and new_stock > old_stock)
    back_in_stock = (old_stock is not None and old_stock <= 0 and new_stock > 0)

    just_went_oos = (new_stock <= 0 and (old_stock is None or old_stock > 0))

    # For the regular notification flow (non-zero stock), only consider changes when new_stock > 0.
    stock_change_nonzero = (stock_changed and new_stock > 0)

    # Always update baseline values so future drops are detected correctly.
    # Avoid overwriting a good stored price with junk (None/N/A).
    new_val_store = data.get("value")
    new_clr_store = data.get("clearanceValue")
    if _parse_price(new_val_store) is None:
        new_val_store = old_val
    if _parse_price(new_clr_store) is None:
        new_clr_store = old_clr

    should_notify = just_went_oos or bool(price_drops) or stock_change_nonzero

    # Build embed with store + item context
    brand_name = data.get("brandName") or row_brand or "Unknown Brand"
    product_label = data.get("productLabel") or row_label or "Unknown Product"
    image_url = _normalize_image_url(data.get("imageUrl")) or _normalize_image_url(row_image_url)
    item_url = data.get("itemUrl") or row_item_url or f"https://www.homedepot.com/p/{item_id}?store={store_id}"
    upc = data.get("upc") or row_upc or "N/A"

    store_meta = STORE_META_BY_ID.get(str(store_id), {})
    store_name = store_meta.get("Name") or "Unknown Store"
    store_address = store_meta.get("Address") or ""
    store_phone = store_meta.get("Phone") or "N/A"

    now_et = datetime.now(ZoneInfo("America/New_York"))

    # 1) Out of stock → ask user whether to remove
    if just_went_oos:
        embed = discord.Embed(
            title="❌ Out of Stock Alert",
            url=item_url,
            color=discord.Color.red(),
            timestamp=now_et,
        )
        embed.description = (
            f"**{brand_name} – {product_label}**\n\n"
            f"**{store_id} – {store_name}**\n"
            f"{store_address}\n"
            f"**Phone:** {store_phone}\n\n"
            "⚠️ **Stock is now 0. Do you want to remove this store from your watchlist?**"
        )
        embed.set_footer(text="Clearance Scout")
        if image_url:
            embed.set_image(url=image_url)
        embed.add_field(
            name="🔍 Item Identifiers",
            value=f"**Item ID:** `{item_id}`\n**UPC:** `{upc}`",
            inline=False,
        )
        view = OutOfStockDecisionView(user_id, item_id, store_id)

        sent_ok, send_exc, transient_failure = await _send_watchlist_dm(user_id, embed, view=view)
        if not sent_ok:
            logging.exception(
                "Failed to send out-of-stock prompt for %s/%s/%s",
                user_id,
                item_id,
                store_id,
                exc_info=send_exc,
            )
            if transient_failure:
                return
        should_notify = sent_ok

    # 2) Price drop / stock drop (non-zero) → notify
    embed = discord.Embed(
        title="Watchlist Update",
        url=item_url,
        color=discord.Color.orange(),
        timestamp=now_et,
    )
    embed.description = (
        f"**{brand_name} – {product_label}**\n\n"
        f"**{store_id} – {store_name}**\n{store_address}"
    )
    embed.set_footer(text="Clearance Scout")
    if image_url:
        embed.set_image(url=image_url)

    if stock_change_nonzero:
        if back_in_stock:
            name = "Back in Stock"
        elif stock_up:
            name = "Stock Increase"
        else:
            name = "Stock Decrease"

        embed.add_field(
            name=name,
            value=f"{old_stock} → {new_stock}",
            inline=True,
        )

    for label, old_p, new_p in price_drops:
        embed.add_field(
            name=f"{label} Drop",
            value=f"${old_p:.2f} → ${new_p:.2f}",
            inline=False,
        )

    embed.add_field(
        name="Item Identifiers",
        value=f"**Item ID:** `{item_id}`\n**UPC:** `{upc}`\n**Stock:** `{new_stock}`",
        inline=False,
    )

    if should_notify and not just_went_oos:
        sent_ok, send_exc, transient_failure = await _send_watchlist_dm(user_id, embed)
        if not sent_ok:
            logging.exception(
                "Failed to send watchlist update for %s/%s/%s",
                user_id,
                item_id,
                store_id,
                exc_info=send_exc,
            )
            if transient_failure:
                return
        should_notify = sent_ok

    try:
        db = get_db()
        if should_notify:
            db.execute(
                """
                UPDATE watchlist
                   SET original_price  = ?,
                       clearance_price = ?,
                       in_store_stock  = ?,
                       last_notified   = ?
                 WHERE user_id=? AND item_id=? AND store_id=?
                """,
                (new_val_store, new_clr_store, new_stock, now_et.isoformat(), user_id, item_id, store_id),
            )
        else:
            db.execute(
                """
                UPDATE watchlist
                   SET original_price  = ?,
                       clearance_price = ?,
                       in_store_stock  = ?
                 WHERE user_id=? AND item_id=? AND store_id=?
                """,
                (new_val_store, new_clr_store, new_stock, user_id, item_id, store_id),
            )
        db.commit()
    except Exception:
        logging.exception("Failed to update watchlist baseline for %s/%s/%s", user_id, item_id, store_id)
    finally:
        try:
            db.close()
        except Exception:
            pass







# ---------------------------- /watch COMMAND ----------------------------
@bot.tree.command(name="watch", description="Add an item to your watchlist to monitor price drops.")
@app_commands.describe(
    itemid="The numeric item ID to monitor.",
    stores="Comma-separated list of numeric store IDs where the item is available."
)
@require_access
@ensure_started
async def watch(interaction: discord.Interaction, itemid: str, stores: str):
    await interaction.response.defer(ephemeral=True)
    user_id = str(interaction.user.id)

    # 1) Validate inputs
    try:
        validate_numeric_input(itemid, "Item ID")
    except ValueError as e:
        return await interaction.followup.send(f"❌ {e}", ephemeral=True)

    store_list = [s.strip() for s in stores.split(",") if s.strip()]
    for store in store_list:
        try:
            validate_numeric_input(store, "Store ID")
        except ValueError as e:
            return await interaction.followup.send(f"❌ {e} in store list: {store}", ephemeral=True)

    # A watch scans every store named and then keeps costing money on the
    # monitor loop, so it is rate limited like the scan it really is.
    if not await _claim_scan_slot(interaction, "watch"):
        return

    # 2) Enforce watchlist size limit
    conn = get_db()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM watchlist WHERE user_id = ?", (user_id,))
        before_count = cur.fetchone()[0]
    finally:
        conn.close()
    if before_count + len(store_list) > MAX_WATCH:
        return await interaction.followup.send(
            f"❌ You can only monitor up to {MAX_WATCH} items. You already have {before_count}.",
            ephemeral=True
        )

    semaphore = asyncio.Semaphore(50)
    db_lock = asyncio.Lock()
    added = []
    failures = {}

    async def process_store(store: str):
        # --- skip if already monitored ---
        async with db_lock:
            conn = get_db()
            try:
                cur = conn.cursor()
                cur.execute(
                    "SELECT 1 FROM watchlist WHERE user_id = ? AND item_id = ? AND store_id = ?",
                    (user_id, itemid, store)
                )
                if cur.fetchone():
                    failures[store] = "Already monitored"
                    return
            finally:
                conn.close()

        async with semaphore:
            uid = f"{user_id}.{itemid}.{store}"
            out_f = make_runtime_file_path(
                prefix=f"clearance_items_{uid}",
                suffix=".jsonl",
                namespace="iteminfo",
            )
            await run_scanner(
                [
                    sys.executable, ITEMSEARCH_SCRIPT,
                    "--item", itemid,
                    "--storeid", store,
                    "--user-id", uid,
                    "--out", out_f,
                ],
                user_id=user_id,
                priority="interactive",
                cwd=BASE_DIR,
            )

            # wait for output
            for _ in range(30):
                if os.path.exists(out_f) and os.path.getsize(out_f) > 0:
                    break
                await asyncio.sleep(1)
            else:
                failures[store] = "timeout"
                cleanup_runtime_artifacts([out_f])
                return

            # load data
            data = tail_last_json(out_f)
            cleanup_runtime_artifacts([out_f])
            if not data:
                failures[store] = "invalid response"
                return

            # parse stock
            try:
                stock = int(data.get("inStoreStock", 0) or 0)
            except (ValueError, TypeError):
                stock = 0

            # --- NEW: skip if already out of stock ---
            if stock <= 0:
                failures[store] = "Out of stock"
                return

            # parse prices...
            raw_val = data.get("value", 0)
            if isinstance(raw_val, str) and raw_val.lower() == "potential penny":
                orig_num, orig_display = 0.0, "N/A"
            else:
                try:
                    orig_num = float(raw_val)
                    orig_display = f"${orig_num:.2f}"
                except (ValueError, TypeError):
                    orig_num, orig_display = 0.0, "N/A"

            raw_clr = data.get("clearanceValue", 0)
            if isinstance(raw_clr, str) and raw_clr.lower() == "potential penny":
                clr_num, clr_display = 0.01, "Potential Penny"
            else:
                try:
                    clr_num = float(raw_clr)
                    clr_display = f"${clr_num:.2f}" if clr_num > 0 else "N/A"
                except (ValueError, TypeError):
                    clr_num, clr_display = 0.0, "N/A"

            def safe_float(key):
                try: return float(data.get(key, 0))
                except (ValueError, TypeError): return 0.0

            dollar_off = safe_float("dollarOff")
            pct_off    = safe_float("percentageOff")

            # text fields
            brand     = data.get("brandName", "")
            label     = data.get("productLabel", "")
            item_url  = data.get("itemUrl", "")
            img_url   = data.get("imageUrl", "")

            # insert into DB
            async with db_lock:
                conn = get_db()
                try:
                    cur = conn.cursor()
                    cur.execute(
                        "SELECT 1 FROM watchlist WHERE user_id = ? AND item_id = ? AND store_id = ?",
                        (user_id, itemid, store)
                    )
                    if cur.fetchone():
                        failures[store] = "Already monitored"
                        return

                    cur.execute("SELECT COUNT(*) FROM watchlist WHERE user_id = ?", (user_id,))
                    current_count = cur.fetchone()[0]
                    if current_count >= MAX_WATCH:
                        failures[store] = f"Watchlist limit reached ({MAX_WATCH})"
                        return

                    cur.execute("""
                        INSERT OR IGNORE INTO watchlist (
                          user_id, item_id, store_id,
                          brand_name, product_label, item_url, image_url, upc, store_zip_code,
                          original_price, dollar_off, percentage_off, clearance_price,
                          in_store_stock, aisle, bay, location_desc, last_notified
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL)
                    """, (
                        user_id, itemid, store,
                        brand, label, item_url, img_url, data.get("upc", ""), data.get("storeZipCode", ""),
                        orig_num, dollar_off, pct_off, clr_num,
                        stock,
                        data.get("AisleBay", {}).get("Aisle", ""),
                        data.get("AisleBay", {}).get("Bay", ""),
                        data.get("AisleBay", {}).get("Location Description", "")
                    ))
                    conn.commit()
                    added.append({
                        "store":        store,
                        "brand":        brand,
                        "label":        label,
                        "orig_display": orig_display,
                        "clr_display":  clr_display,
                        "img_url":      img_url
                    })
                except Exception as e:
                    failures[store] = f"DB error: {e}"
                finally:
                    conn.close()

    # run all tasks
    await asyncio.gather(*(process_store(s) for s in store_list))

    # build response embed
    if added:
        conn = get_db()
        try:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM watchlist WHERE user_id = ?", (user_id,))
            after_count = cur.fetchone()[0]
        finally:
            conn.close()

        first = added[0]
        embed = discord.Embed(
            title="Watchlist Update ✅",
            description=(
                f"Item **{itemid}** added for **{len(added)}** store(s): "
                f"{', '.join(a['store'] for a in added)}"
            ),
            color=discord.Color.green(),
            timestamp=datetime.now(ZoneInfo("America/New_York"))
        )
        embed.set_thumbnail(url=first["img_url"])
        embed.add_field(
            name="Product",
            value=f"**{first['brand']}** – {first['label']}",
            inline=False
        )
        embed.add_field(name="Initial Price", value=first["orig_display"], inline=True)
        embed.add_field(name="Clearance Price", value=first["clr_display"], inline=True)
        embed.add_field(name="Slots Used", value=f"{after_count}/{MAX_WATCH}", inline=True)

        if failures:
            fail_txt = "\n".join(f"- {s}: {msg}" for s, msg in failures.items())
            embed.add_field(name="❌ Skipped/Failed", value=fail_txt, inline=False)

        await interaction.followup.send(embed=embed, ephemeral=True)

    else:
        msgs = "\n".join(f"- {s}: {msg}" for s, msg in failures.items())
        await interaction.followup.send(f"❌ Item not added:\n{msgs}", ephemeral=True)


# ---------------------------- /mywatchlist COMMAND ----------------------------
@bot.tree.command(name="mywatchlist", description="Deprecated — links to the web dashboard where your watchlist lives.")
@require_access
async def mywatchlist(interaction: discord.Interaction):
    # Fetch the base URL from environment
    base_url = os.getenv("BASE_URL") or ""
    full_url = f"{base_url.rstrip('/')}/monitor" if base_url else "https://example.com/monitor"
    
    # Inform the user that this command is being removed, embedding the link into "official website"
    message = (
        "This command is being removed. "
        "To check your watched items, please visit the [official website]("
        f"{full_url}"
        ")."
    )
    await interaction.response.send_message(message, ephemeral=True)

# ---------------------------- /iteminfo COMMAND ----------------------------
@bot.tree.command(name="iteminfo", description="Get clearance item info.")
@app_commands.describe(
    searchterm="The numeric Search Term to retrieve info for.",
    state="The state to scan stores in. (Provide full name or abbreviation.)",
    scanall="Include this flag to scan all stores.",
    storeid="The specific numeric Store ID to scan.",
    clearance_only="Select to only include items with a valid clearance price.",
    sort_stock="Select to sort results by in-store stock (high to low).",
    sort_price="Select to sort results by original price (low to high)."
)
@require_access
@ensure_started
async def item_info(
    interaction: discord.Interaction,
    searchterm: str,
    storeid: str = None,
    state: str = None,
    scanall: bool = False,
    clearance_only: bool = False,
    sort_stock: bool = False,
    sort_price: bool = False
):
    user_id   = str(interaction.user.id)
    now       = datetime.now(ZoneInfo("America/New_York"))

    async def _send_ephemeral(msg: str):
        try:
            if interaction.response.is_done():
                await interaction.followup.send(msg, ephemeral=True)
            else:
                await interaction.response.send_message(msg, ephemeral=True)
            return True
        except discord.NotFound:
            logging.warning("[ITEMINFO] Interaction expired before response could be sent.")
            return False

    # Defer ASAP to avoid 10062 Unknown interaction when heavy checks run first.
    try:
        if not interaction.response.is_done():
            await interaction.response.defer(ephemeral=True)
    except discord.NotFound:
        logging.warning("[ITEMINFO] Interaction expired before defer.")
        return

    # ─── 1) Check that only one of (state, storeid, scanall) is provided ─────────
    flag_count = sum(bool(flag) for flag in [state, storeid, scanall])
    if flag_count > 1:
        await _send_ephemeral(
            "❌ You can only use one flag at a time: state, scanall, or storeid.",
        )
        return

    # ─── 2) Rate limiting for non-admin users ────────────────────────────────────
    admin_ids = [adm.strip() for adm in ADMIN.split(",") if adm.strip()]
    is_admin  = user_id in admin_ids
    infinite_scans_enabled = runtime_infinite_scans_enabled()
    tier = get_user_tier(interaction)
    enforce_limits = (not is_admin) and (not infinite_scans_enabled)
    cooldown = 0
    state_limit = -1
    scanall_limit = -1
    current_week = get_current_week_start()
    iteminfo_usage = usage_iteminfo_flags.get(
        user_id,
        {"week_start": current_week, "state": 0, "scanall": 0},
    )
    if iteminfo_usage.get("week_start") != current_week:
        iteminfo_usage = {"week_start": current_week, "state": 0, "scanall": 0}

    if tier in ("basic", "state", "national"):
        cooldown, state_limit, scanall_limit = runtime_iteminfo_limits_for_tier(tier)
    elif tier == "none":
        state_limit = 0
        scanall_limit = 0

    if enforce_limits:
        last_used = iteminfo_last_command.get(user_id)
        if last_used and (now - last_used).total_seconds() < cooldown:
            await _send_ephemeral(f"❌ Please wait at least {cooldown} seconds between /iteminfo commands.")
            return

        if state and state_limit != -1 and iteminfo_usage.get("state", 0) >= state_limit:
            await _send_ephemeral(f"❌ You have reached your limit for the state flag ({state_limit}/week).")
            return

        if scanall:
            if not runtime_scanall_enabled():
                await _send_ephemeral("❌ Scan-all is currently unavailable. Please try again later.")
                return
            if scanall_limit != -1 and iteminfo_usage.get("scanall", 0) >= scanall_limit:
                await _send_ephemeral(f"❌ You have reached your limit for the scanall flag ({scanall_limit}/week).")
                return

    logging.info(
        f"[ITEMINFO] User {interaction.user} (ID: {user_id}) ran /iteminfo "
        f"with searchterm={searchterm}, state={state}, scanall={scanall}, "
        f"storeid={storeid}, clearance_only={clearance_only}, "
        f"sort_stock={sort_stock}, sort_price={sort_price}"
    )
    log_user_activity_event(
        source="bot",
        action="iteminfo_request",
        user_id=user_id,
        username=str(interaction.user),
        guild_id=str(interaction.guild_id or ""),
        details={
            "item_id": searchterm,
            "state": state or "",
            "scanall": bool(scanall),
            "storeid": storeid or "",
            "clearance_only": bool(clearance_only),
            "sort_stock": bool(sort_stock),
            "sort_price": bool(sort_price),
        },
    )

    if not interaction.response.is_done():
        await interaction.response.defer()

    # ─── 3) Input validation ───────────────────────────────────────────────────
    # Normalize: allow digits with optional dashes (e.g., 102-100-1009)
    searchterm = searchterm.replace("-", "").strip()
    if not searchterm.isdigit():
        await interaction.followup.send("❌ Search Term must be numeric.", ephemeral=True)
        return
    if storeid and not storeid.isdigit():
        await interaction.followup.send("❌ Store ID must be numeric.", ephemeral=True)
        return

    # ─── 4) Normalize and validate state (if provided) ─────────────────────────
    state_abbrev = None
    if state:
        valid_states = {
            "alabama": "AL", "al": "AL",
            "alaska": "AK", "ak": "AK",
            "arizona": "AZ", "az": "AZ",
            "arkansas": "AR", "ar": "AR",
            "california": "CA", "ca": "CA",
            "colorado": "CO", "co": "CO",
            "connecticut": "CT", "ct": "CT",
            "delaware": "DE", "de": "DE",
            "florida": "FL", "fl": "FL",
            "georgia": "GA", "ga": "GA",
            "hawaii": "HI", "hi": "HI",
            "idaho": "ID", "id": "ID",
            "illinois": "IL", "il": "IL",
            "indiana": "IN", "in": "IN",
            "iowa": "IA", "ia": "IA",
            "kansas": "KS", "ks": "KS",
            "kentucky": "KY", "ky": "KY",
            "louisiana": "LA", "la": "LA",
            "maine": "ME", "me": "ME",
            "maryland": "MD", "md": "MD",
            "massachusetts": "MA", "ma": "MA",
            "michigan": "MI", "mi": "MI",
            "minnesota": "MN", "mn": "MN",
            "mississippi": "MS", "ms": "MS",
            "missouri": "MO", "mo": "MO",
            "montana": "MT", "mt": "MT",
            "nebraska": "NE", "ne": "NE",
            "nevada": "NV", "nv": "NV",
            "new hampshire": "NH", "nh": "NH",
            "new jersey": "NJ", "nj": "NJ",
            "new mexico": "NM", "nm": "NM",
            "new york": "NY", "ny": "NY",
            "north carolina": "NC", "nc": "NC",
            "north dakota": "ND", "nd": "ND",
            "ohio": "OH", "oh": "OH",
            "oklahoma": "OK", "ok": "OK",
            "oregon": "OR", "or": "OR",
            "pennsylvania": "PA", "pa": "PA",
            "rhode island": "RI", "ri": "RI",
            "south carolina": "SC", "sc": "SC",
            "south dakota": "SD", "sd": "SD",
            "tennessee": "TN", "tn": "TN",
            "texas": "TX", "tx": "TX",
            "utah": "UT", "ut": "UT",
            "vermont": "VT", "vt": "VT",
            "virginia": "VA", "va": "VA",
            "washington": "WA", "wa": "WA",
            "west virginia": "WV", "wv": "WV",
            "wisconsin": "WI", "wi": "WI",
            "wyoming": "WY", "wy": "WY"
        }
        normalized = state.strip().lower()
        if normalized not in valid_states:
            await interaction.followup.send(
                "❌ Invalid state provided. Please enter a correct U.S. state name or abbreviation.",
                ephemeral=True
            )
            return
        state_abbrev = valid_states[normalized]

    # ─── 5) Build base command_args up front ───────────────────────────────────
    unique_user_id = f"{user_id}.{searchterm}"
    output_file = make_runtime_file_path(
        prefix=f"clearance_items_{unique_user_id}",
        suffix=".jsonl",
        namespace="iteminfo",
    )
    summary_file = make_runtime_file_path(
        prefix=f"clearance_items_{unique_user_id}.summary",
        suffix=".json",
        namespace="iteminfo",
    )
    failed_pairs_file = make_runtime_file_path(
        prefix=f"clearance_items_{unique_user_id}.failed_pairs",
        suffix=".json",
        namespace="iteminfo",
    )
    command_args   = [
        sys.executable,
        ITEMSEARCH_SCRIPT,
        "--item", searchterm,
        "--user-id", unique_user_id,
        "--out", output_file,
        "--summary-out", summary_file,
        "--failed-pairs-out", failed_pairs_file,
    ]
    # Item searches are API-first. Browser mode is only added by explicit
    # force envs or by the targeted failed-pair fallback below.

    # ─── 6) Fallback to default store if no flags given ────────────────────────
    if not (state_abbrev or storeid or scanall):
        conn = get_db()
        try:
            cur = conn.cursor()
            cur.execute("SELECT stores_json FROM user_settings WHERE user_id = ?", (user_id,))
            row = cur.fetchone()
        finally:
            conn.close()

        if row and row["stores_json"]:
            try:
                store_list = json.loads(row["stores_json"])
            except json.JSONDecodeError:
                store_list = []
        else:
            store_list = []

        if not store_list:
            await interaction.followup.send(
                "❌ You have no default stores set. Please run `/start` first or contact an admin.",
                ephemeral=True
            )
            return

        # Use the first store in that saved list
        storeid = store_list[0]

        # Append the --store-id flag to command_args
        command_args.extend(["--storeid", storeid])

        # Notify the user which store is being scanned, explicitly labeling the store ID
        start_msg = (
            f"🔎 Scanning Store {storeid} for Search Term `{searchterm}` "
        )

    else:
        # ─── 7) The user provided (scanall, or state_abbrev, or storeid) ──────────
        force_iteminfo_browser = (
            os.getenv("ITEMINFO_FORCE_BROWSER", "0").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        if scanall:
            command_args.append("--scan-all")
            if force_iteminfo_browser:
                command_args.append("--browser")
            start_msg = f"🔎 Scanning ALL stores for Search Term `{searchterm}`..."
        elif state_abbrev:
            command_args.extend(["--state", state_abbrev.lower()])
            if force_iteminfo_browser:
                command_args.append("--browser")
            start_msg = f"🔎 Scanning {state_abbrev.upper()} for Search Term `{searchterm}`..."
        elif storeid:
            command_args.extend(["--storeid", storeid])
            start_msg = f"🔎 Scanning Store {storeid} for Search Term `{searchterm}`..."
        else:
            await interaction.followup.send(
                "❌ Unexpected error: no flags provided and no default store found.",
                ephemeral=True
            )
            return

    if (
        not (scanall or state_abbrev)
        and os.getenv("ITEMINFO_SINGLE_STORE_NO_AUTO_COOKIE", "").lower() in {"1", "true", "yes", "on"}
    ):
        command_args.append("--no-auto-cookie")

    # ─── 8) If state-tier user, enforce locked‐in default state ─────────────────
    if state_abbrev:
        tier = get_user_tier(interaction)
        if tier == "state":
            conn = get_db()
            try:
                db_cursor = conn.cursor()
                db_cursor.execute(
                    "SELECT state FROM state_access WHERE user_id = ?",
                    (user_id,),
                )
                row = db_cursor.fetchone()
            finally:
                conn.close()
            if row:
                stored_state = row[0]
                if state_abbrev.upper() != stored_state.upper():
                    await interaction.followup.send(
                        f"❌ You have already set your default state to {stored_state}. "
                        "You cannot scan a different state. (Contact an admin to change your default state.)",
                        ephemeral=True
                    )
                    return
                state_abbrev = stored_state
            else:
                view = ConfirmView()
                await interaction.followup.send(
                    f"You're a state‐level user. Your default state will be set to "
                    f"{state_abbrev.upper()} permanently. You cannot change this later. Proceed?",
                    view=view,
                    ephemeral=True
                )
                await view.wait()
                if view.value is None or not view.value:
                    await interaction.followup.send("Operation cancelled.", ephemeral=True)
                    return
                conn = get_db()
                try:
                    db_cursor = conn.cursor()
                    db_cursor.execute(
                        "INSERT INTO state_access (user_id, state) VALUES (?, ?)",
                        (user_id, state_abbrev.upper()),
                    )
                    conn.commit()
                finally:
                    conn.close()

    # ─── 9) Send "please wait" embed ───────────────────────────────────────────
    waiting_embed = discord.Embed(
        title="⏳ Scanning for Clearance Info",
        description=start_msg,
        color=discord.Color.blurple()
    )
    waiting_embed.set_footer(text="Please wait; this may take a few seconds…")
    await interaction.followup.send(embed=waiting_embed, ephemeral=True)

    # ─── 10) Run itemsearch.py and wait for output file ───────────────────────
    desired_browsers = int(
        os.getenv(
            "ITEMINFO_HEAVY_DESIRED_BROWSERS",
            str(max(DEFAULT_INTERACTIVE_MULTI_BROWSER, ITEMINFO_HEAVY_DESIRED_BROWSERS)),
        )
    )
    if not (scanall or state_abbrev):
        desired_browsers = DEFAULT_INTERACTIVE_MULTI_BROWSER
    if scanall and "--browser" in command_args:
        if "--multi-browser" not in command_args:
            command_args.extend(["--multi-browser", str(max(2, desired_browsers))])
        command_args.extend(
            [
                "--browser-batch-size",
                str(max(1, int(os.getenv("ITEMINFO_SCANALL_BROWSER_BATCH_SIZE", "12")))),
                "--browser-batch-delay",
                str(max(0.0, float(os.getenv("ITEMINFO_SCANALL_BROWSER_BATCH_DELAY", "0.5")))),
                "--browser-batch-jitter",
                str(max(0.0, float(os.getenv("ITEMINFO_SCANALL_BROWSER_BATCH_JITTER", "0.25")))),
            ]
        )

    iteminfo_timeout_secs = _interactive_iteminfo_timeout_secs(
        scanall=scanall,
        state=state_abbrev,
    )
    logging.info(
        "[ITEMINFO] launching itemsearch with timeout=%ss scanall=%s state=%s desired_browsers=%s browser_mode=%s",
        iteminfo_timeout_secs,
        scanall,
        state_abbrev or "",
        desired_browsers,
        "--browser" in command_args,
    )
    initial_requested_browsers = desired_browsers if "--browser" in command_args else 0
    stdout, stderr = await run_script_async(
        command_args,
        timeout=iteminfo_timeout_secs,
        priority="interactive",
        user_id=user_id,
        cwd=BASE_DIR,
        requested_browsers=initial_requested_browsers,
    )
    logging.info("[ITEMINFO] itemsearch.py stdout:\n%s", stdout)
    if stderr:
        logging.warning("[ITEMINFO] itemsearch.py stderr:\n%s", stderr)
        if "Failed to convert SKU" in stderr:
            cleanup_runtime_artifacts([output_file, summary_file, failed_pairs_file])
            await interaction.followup.send(
                "❌ Invalid SKU provided. No results found for this SKU.",
                ephemeral=True
            )
            return

    browser_fallback_enabled = (
        os.getenv("ITEMINFO_BROWSER_FALLBACK", "1").strip().lower()
        in {"1", "true", "yes", "on"}
    )
    direct_failed_pairs = _scanner_failed_pair_count(failed_pairs_file)
    if (
        browser_fallback_enabled
        and "--browser" not in command_args
        and (scanall or state_abbrev)
        and direct_failed_pairs > 0
    ):
        fallback_output_file = make_runtime_file_path(
            prefix=f"clearance_items_{unique_user_id}.browser_fallback",
            suffix=".jsonl",
            namespace="iteminfo",
        )
        fallback_summary_file = make_runtime_file_path(
            prefix=f"clearance_items_{unique_user_id}.browser_fallback.summary",
            suffix=".json",
            namespace="iteminfo",
        )
        fallback_failed_pairs_file = make_runtime_file_path(
            prefix=f"clearance_items_{unique_user_id}.browser_fallback.failed_pairs",
            suffix=".json",
            namespace="iteminfo",
        )
        fallback_cmd = [
            sys.executable,
            ITEMSEARCH_SCRIPT,
            "--item", searchterm,
            "--user-id", f"{unique_user_id}.browser_fallback",
            "--out", fallback_output_file,
            "--summary-out", fallback_summary_file,
            "--failed-pairs-out", fallback_failed_pairs_file,
            "--pairs-file", failed_pairs_file,
            "--browser",
            "--multi-browser", str(max(1, desired_browsers)),
        ]
        if scanall:
            fallback_cmd.append("--scan-all")
            fallback_cmd.extend(
                [
                    "--browser-batch-size",
                    str(max(1, int(os.getenv("ITEMINFO_SCANALL_BROWSER_BATCH_SIZE", "12")))),
                    "--browser-batch-delay",
                    str(max(0.0, float(os.getenv("ITEMINFO_SCANALL_BROWSER_BATCH_DELAY", "0.5")))),
                    "--browser-batch-jitter",
                    str(max(0.0, float(os.getenv("ITEMINFO_SCANALL_BROWSER_BATCH_JITTER", "0.25")))),
                ]
            )
        else:
            fallback_cmd.extend(["--state", state_abbrev.lower()])

        logging.warning(
            "[ITEMINFO] API pass left %s pair(s) unresolved; running browser fallback for failed pairs only",
            direct_failed_pairs,
        )
        fb_stdout, fb_stderr = await run_script_async(
            fallback_cmd,
            timeout=iteminfo_timeout_secs,
            priority="interactive",
            user_id=user_id,
            cwd=BASE_DIR,
            requested_browsers=max(1, desired_browsers),
        )
        if fb_stdout:
            logging.info("[ITEMINFO] browser fallback stdout:\n%s", fb_stdout[:1200])
        if fb_stderr:
            logging.warning("[ITEMINFO] browser fallback stderr:\n%s", fb_stderr)
        appended = _append_jsonl_unique(output_file, fallback_output_file)
        logging.info("[ITEMINFO] browser fallback appended %s recovered record(s)", appended)
        cleanup_runtime_artifacts([fallback_output_file, fallback_summary_file, fallback_failed_pairs_file])

    for _ in range(30):
        if os.path.exists(output_file) and os.path.getsize(output_file) > 0:
            break
        await asyncio.sleep(1)
    else:
        cleanup_runtime_artifacts([output_file, summary_file, failed_pairs_file])
        await interaction.followup.send(
            "❌ The script did not generate a valid output.",
            ephemeral=True
        )
        return

    with open(output_file, "r") as f:
        lines = f.readlines()
    cleanup_runtime_artifacts([output_file, summary_file, failed_pairs_file])

    if not lines:
        await interaction.followup.send(
            "❌ No data was found for that item.",
            ephemeral=True
        )
        return

    if enforce_limits:
        completed_at = datetime.now(ZoneInfo("America/New_York"))
        iteminfo_last_command[user_id] = completed_at
        _save_iteminfo_cooldown(user_id)
        updated_usage = dict(iteminfo_usage)
        if state_abbrev:
            updated_usage["state"] = int(updated_usage.get("state", 0)) + 1
        if scanall:
            updated_usage["scanall"] = int(updated_usage.get("scanall", 0)) + 1
        usage_iteminfo_flags[user_id] = updated_usage
        _save_usage_iteminfo(user_id)

    # ─── 11) SINGLE‐STORE SCAN Branch ─────────────────────────────────────────
    if storeid and not scanall and not state_abbrev:
        data       = json.loads(lines[-1])
        price_val  = fmt_price(data.get("value", "N/A"))
        dollar_off = fmt_price(data.get("dollarOff", "N/A"))
        pct_off    = data.get("percentageOff", "N/A")
        clear_val  = fmt_price(data.get("clearanceValue", "N/A"))
        stock_val  = data.get("inStoreStock", "N/A")
        aisle      = data.get("AisleBay", {}).get("Aisle", "N/A")
        bay        = data.get("AisleBay", {}).get("Bay", "N/A")
        sid_val    = data.get("storeId", "N/A")
        zip_code   = data.get("storeZipCode", "N/A")
        upc_val    = data.get("upc", "N/A")
        brand_name = data.get("brandName", "Unknown Brand")
        prod_name  = data.get("productLabel", "Unknown Product")
        item_url   = data.get("itemUrl", "#")
        image_url  = data.get("imageUrl", None)

        barcode_url = (
            "https://barcodes.pro/get/generator"
            f"?f=jpg&s=upca&d={upc_val}"
            "&cm=%23000000&sf=4&sy=1.5&ts=20&th=20"
        )

        single_embed = discord.Embed(
            title=f"{brand_name} – {prod_name}",
            url=item_url,
            color=discord.Color.orange()
        )
        if image_url:
            single_embed.set_thumbnail(url=image_url)

        single_embed.add_field(name="💲 **Original Price**", value=price_val, inline=True)
        single_embed.add_field(
            name="💸 **Discount**",
            value=f"{dollar_off} *(~{pct_off}% off)*",
            inline=True
        )
        single_embed.add_field(name="🔖 **Clearance Price**", value=clear_val, inline=True)
        single_embed.add_field(
            name="📦 **In-Store Stock**", value=f"{stock_val}", inline=True
        )
        single_embed.add_field(name="🏪 **Store ID**", value=f"{sid_val}", inline=True)
        single_embed.add_field(name="📍 **Store Zip**", value=f"{zip_code}", inline=True)
        single_embed.add_field(
            name="🗺️ **Aisle/Bay**", value=f"Aisle {aisle}, Bay {bay}", inline=False
        )
        single_embed.set_image(url=barcode_url)
        single_embed.set_footer(
            text="Click the button below to add this item to your watchlist."
        )

        class AddToWatchlistView(discord.ui.View):
            def __init__(self, user_id: str, data: dict):
                super().__init__(timeout=60)
                self.user_id = user_id
                self.data    = data

            @discord.ui.button(label="Add to Watchlist", style=discord.ButtonStyle.green)
            async def add_button(self, interaction: discord.Interaction, button: discord.ui.Button):
                conn = get_db()
                cur  = conn.cursor()
                d    = self.data
                item = d["itemId"]
                store= d["storeId"]

                # 1) Already exists?
                cur.execute(
                    "SELECT COUNT(*) FROM watchlist WHERE user_id=? AND item_id=? AND store_id=?",
                    (self.user_id, item, store)
                )
                if cur.fetchone()[0] > 0:
                    await interaction.response.send_message("❌ Already on your watchlist.", ephemeral=True)
                    conn.close()
                    return

                # 2) Slot limit
                cur.execute("SELECT COUNT(*) FROM watchlist WHERE user_id=?", (self.user_id,))
                if cur.fetchone()[0] >= MAX_WATCH:
                    await interaction.response.send_message(
                        f"❌ You’ve reached your {MAX_WATCH}-item limit.", ephemeral=True
                    )
                    conn.close()
                    return

                # 3) Extract every needed field
                brand    = d.get("brandName", "")
                label    = d.get("productLabel", "")
                url      = d.get("itemUrl", "")
                img_url  = d.get("imageUrl", "")
                upc      = d.get("upc", "")
                zipc     = d.get("storeZipCode", "")
                orig     = float(d.get("value") or 0)
                dollar   = float(d.get("dollarOff") or 0)
                pct      = float(d.get("percentageOff") or 0)
                clr      = float(d.get("clearanceValue") or 0)
                stock    = int(d.get("inStoreStock") or 0)
                aisle    = d.get("AisleBay", {}).get("Aisle", "")
                bay      = d.get("AisleBay", {}).get("Bay", "")
                loc      = d.get("AisleBay", {}).get("Location Description", "")
                ts       = datetime.utcnow().isoformat()

                # 4) Insert into watchlist DB
                cur.execute("""
                    INSERT OR IGNORE INTO watchlist (
                        user_id, item_id, store_id,
                        brand_name, product_label, item_url, image_url, upc, store_zip_code,
                        original_price, dollar_off, percentage_off, clearance_price,
                        in_store_stock, aisle, bay, location_desc, last_notified,
                        current_value, current_clearance_value
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (
                    self.user_id, item, store,
                    brand, label, url, img_url, upc, zipc,
                    orig, dollar, pct, clr,
                    stock, aisle, bay, loc, ts,
                    orig, clr
                ))
                conn.commit()
                conn.close()

                await interaction.response.send_message("✅ Item added to your watchlist!", ephemeral=True)

        view = AddToWatchlistView(user_id, data)
        await interaction.followup.send(embed=single_embed, view=view)
        return

    # ─── 12) MULTI‐STORE SCAN Branch (CSV) ─────────────────────────────────────
    data_list = []
    store_address_map = {}
    try:
        all_states = get_stores_by_state()
        for _state_key, store_list in all_states.items():
            for store_info in store_list:
                sid = store_info["storeId"]
                store_address_map[sid] = store_info.get("Address", "N/A")
    except Exception as e:
        logging.warning("Error loading stores_by_state.json: %s", e)
        all_states = {}

    # parse the JSONL output
    for line in lines:
        try:
            entry = json.loads(line)
            data_list.append(entry)
        except json.JSONDecodeError:
            continue

    # filter out zero/none stock
    filtered_data = []
    for d in data_list:
        sv = d.get("inStoreStock", 0)
        try:
            if isinstance(sv, str) and sv.lower() == "out of stock":
                continue
            if float(sv) <= 0:
                continue
        except (ValueError, TypeError):
            continue
        filtered_data.append(d)

    # clearance_only filter
# clearance_only filter (treat "Potential Penny" as a valid clearance value)
    if clearance_only:
        filtered_data = [
            d for d in filtered_data
            if _parse_price(d.get("clearanceValue")) is not None
        ]

    # tag each row with its state for CSV
    def get_state_for_row(r):
        sid = r.get("storeId", "")
        if scanall:
            return next(
                (st for st, lst in all_states.items() if any(s["storeId"] == sid for s in lst)),
                "ALL"
            )
        return state_abbrev.upper()

    for r in filtered_data:
        r["__csv_state"] = get_state_for_row(r)

# sorting key (robust to strings and "Potential Penny")
    def _safe_num(x, default):
        v = _parse_price(x)
        try:
            return float(v) if v is not None else float(default)
        except Exception:
            return float(default)

    def sort_key(d):
        sid   = str(d.get("storeId", ""))
        stock = _safe_num(d.get("inStoreStock", 0), 0)
        clr   = _safe_num(d.get("clearanceValue", float("inf")), float("inf"))
        if sort_stock and sort_price:
            return (-stock, clr, sid)
        if sort_stock:
            return (-stock, sid)
        if sort_price:
            return (clr, sid)
        return (d["__csv_state"], sid)

    if sort_stock or sort_price:
        filtered_data.sort(key=sort_key)
    else:
        filtered_data.sort(key=lambda x: (x["__csv_state"], x.get("storeId", "")))

    # build and send CSV
    import csv
    buf    = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        "State", "Store ID", "Item ID", "Brand",
        "Original Price", "Clearance Price", "Stock", "Address"
    ])
    for d in filtered_data:
        writer.writerow([
            d["__csv_state"],
            d.get("storeId", ""),
            d.get("itemId", ""),
            d.get("brandName", ""),
            fmt_price(d.get("value", "")),
            fmt_price(d.get("clearanceValue", "")),
            d.get("inStoreStock", ""),
            store_address_map.get(d.get("storeId", ""), "")
        ])
    if not filtered_data:
        scanned = len(data_list)
        if not scanned:
            summary = (
                f"⚠️ No store data came back for `{searchterm}`. That is a scan "
                "problem rather than an answer — please try again in a few minutes."
            )
        else:
            in_stock = sum(
                1 for d in data_list
                if str(d.get("inStoreStock", "")).replace(".", "", 1).isdigit()
                and float(d.get("inStoreStock") or 0) > 0
            )
            on_clearance = sum(
                1 for d in data_list if _parse_price(d.get("clearanceValue")) is not None
            )
            summary = (
                f"🔍 Checked **{scanned}** store(s) for `{searchterm}` and found "
                "nothing to list.\n\n"
                f"• in stock: **{in_stock}**\n"
                f"• on clearance: **{on_clearance}**\n\n"
            )
            if clearance_only and on_clearance == 0 and in_stock:
                summary += (
                    "The item is stocked but not discounted anywhere scanned. "
                    "Re-run without **clearance only** to see stock levels."
                )
            else:
                summary += "The scan completed — this item just is not available there."
        await interaction.followup.send(content=summary)
        return

    buf.seek(0)
    csv_name = f"results_{searchterm}_{user_id}.csv"
    csv_file = discord.File(io.BytesIO(buf.getvalue().encode()), filename=csv_name)
    await interaction.followup.send(
        content=f"✅ Here are your results! (**{len(filtered_data)}** of {len(data_list)} store(s) scanned had stock)",
        file=csv_file,
    )
        
# ---------------------------- /findstores COMMAND ----------------------------
@bot.tree.command(name="findstores", description="Find the 8 closest Home Depot stores based on a ZIP code.")
@app_commands.describe(zip_code="Enter your ZIP code to find the nearest stores.")
@require_access
@ensure_started
async def findstores(interaction: discord.Interaction, zip_code: str):
    user_id = str(interaction.user.id)
    try:
        await interaction.response.defer(ephemeral=True)
    except discord.NotFound:
        logging.warning("findstores: interaction expired before defer for user=%s zip=%s", interaction.user.id, zip_code)
        return
    output_filename = make_runtime_file_path(
        prefix=f"store_search_output_{user_id}",
        suffix=".json",
        namespace="iteminfo",
    )
    command_args = [sys.executable, script_path("find_stores.py"), user_id, zip_code, output_filename]
    result = await run_managed_subprocess_async(
        cmd=command_args,
        timeout=90,
        cwd=BASE_DIR,
    )
    stderr = result.get("stderr", "")
    if result.get("returncode") != 0:
        cleanup_runtime_artifacts([output_filename])
        await safe_followup_send(interaction, content=f"❌ Error finding stores: {stderr}", ephemeral=True)
        return
    if not os.path.exists(output_filename):
        await safe_followup_send(interaction, content="❌ No results found for the given ZIP code.", ephemeral=True)
        return
    with open(output_filename, "r") as f:
        data = json.load(f)
    stores = data.get("stores", [])
    if not stores:
        await safe_followup_send(interaction, content="❌ No stores found near this ZIP code.", ephemeral=True)
        return
    embed = discord.Embed(
        title=f"🏬 Closest Home Depot Stores Near {zip_code}",
        description="Click an address to open in Google Maps.",
        color=discord.Color.orange()
    )
    for store in stores:
        store_id = store.get("storeId", "N/A")
        name = store.get("name", "Unknown Store")
        address = store.get("address", {})
        phone = store.get("phone", "No Phone Number")
        street = address.get("street", "Unknown Street")
        city = address.get("city", "Unknown City")
        state_val = address.get("state", "Unknown State")
        postal_code = address.get("postalCode", "Unknown ZIP")
        address_query = urllib.parse.quote(f"{street}, {city}, {state_val} {postal_code}")
        maps_url = f"https://www.google.com/maps/search/?api=1&query={address_query}"
        embed.add_field(
            name=f"🏪 **{name}** (ID: `{store_id}`)",
            value=f"📍 **[ {street}, {city}, {state_val} {postal_code} ]({maps_url})**\n📞 **Phone:** {phone}",
            inline=False
        )
    await safe_followup_send(interaction, embed=embed, ephemeral=True)
    cleanup_runtime_artifacts([output_filename])

# ---------------------------- /trigger_scan COMMAND (ADMIN ONLY) ----------------------------
@bot.tree.command(name="trigger_scan", description="Manually trigger the price drop checker (Admin Only).")
async def trigger_scan(interaction: discord.Interaction):
    if not is_admin_user(interaction.user.id):
        await interaction.response.send_message("❌ You are not authorized to trigger a scan.", ephemeral=True)
        return
    logging.info(f"[TRIGGER_SCAN] Admin {interaction.user} (ID: {interaction.user.id}) ran /trigger_scan")
    await interaction.response.send_message("🔄 Triggering price drop scan... This runs in the background via monitor_watchlist.", ephemeral=True)
    # Manually invoke the monitor_watchlist coroutine (normally runs on a loop)
    bot.loop.create_task(monitor_watchlist())
    await interaction.followup.send("✅ Price drop scan has been triggered. Check logs for progress.", ephemeral=True)

# ---------------------------- Confirmation View (Reused) ----------------------------
class ConfirmView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=30)
        self.value = None

    @discord.ui.button(label="Yes", style=discord.ButtonStyle.green)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.value = True
        self.stop()
        await interaction.response.defer()

    @discord.ui.button(label="No", style=discord.ButtonStyle.red)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.value = False
        self.stop()
        await interaction.response.defer()

# ---------------------------- /clearwatch COMMAND ----------------------------
@bot.tree.command(name="clearwatch", description="Clear all items from your watchlist.")
async def clearwatch(interaction: discord.Interaction):
    user_id = str(interaction.user.id)
    logging.info(f"[CLEARWATCH] User {interaction.user} (ID: {user_id}) ran /clearwatch")
    view = ConfirmView()
    await interaction.response.send_message("Are you sure you want to clear your watchlist?", view=view, ephemeral=True)
    await view.wait()
    if view.value is None:
        await interaction.followup.send("⏰ Confirmation timed out. Your watchlist was not cleared.", ephemeral=True)
    elif view.value:
        try:
            db_conn = None
            db_conn = get_db()
            db_cursor = db_conn.cursor()
            db_cursor.execute("DELETE FROM watchlist WHERE user_id = ?", (user_id,))
            db_conn.commit()
            await interaction.followup.send("✅ Your watchlist has been cleared.", ephemeral=True)
        except Exception as e:
            await interaction.followup.send(f"❌ Error clearing watchlist: {e}", ephemeral=True)
        finally:
            try:
                db_conn.close()
            except Exception:
                pass
    else:
        await interaction.followup.send("Operation cancelled. Your watchlist remains unchanged.", ephemeral=True)

# ---------------------------- /removewatch COMMAND ----------------------------
@bot.tree.command(name="removewatch", description="Remove an item from your watchlist.")
@app_commands.describe(itemid="The item ID to remove.", store="The store ID (if applicable).")
async def unwatch(interaction: discord.Interaction, itemid: str, store: str = None):
    user_id = str(interaction.user.id)
    logging.info(f"[REMOVEWATCH] User {interaction.user} (ID: {user_id}) ran /removewatch with itemid={itemid} and store={store}")
    view = ConfirmView()
    confirm_text = f"Are you sure you want to remove the watchlist entry for item {itemid}" + (f" at store {store}?" if store else "?")
    await interaction.response.send_message(confirm_text, view=view, ephemeral=True)
    await view.wait()
    if view.value is None:
        await interaction.followup.send("⏰ Confirmation timed out. Operation cancelled.", ephemeral=True)
        return
    if not view.value:
        await interaction.followup.send("Operation cancelled.", ephemeral=True)
        return
    try:
        db_conn = None
        db_conn = get_db()
        db_cursor = db_conn.cursor()
        if store:
            db_cursor.execute("DELETE FROM watchlist WHERE user_id = ? AND item_id = ? AND store_id = ?", (user_id, itemid, store))
        else:
            db_cursor.execute("DELETE FROM watchlist WHERE user_id = ? AND item_id = ?", (user_id, itemid))
        db_conn.commit()
        await interaction.followup.send("✅ Watchlist entry removed.", ephemeral=True)
    except Exception as e:
        await interaction.followup.send(f"❌ Error removing watchlist entry: {e}", ephemeral=True)
    finally:
        try:
            db_conn.close()
        except Exception:
            pass

# ---------------------------- /restart COMMAND (ADMIN ONLY) ----------------------------
@bot.tree.command(name="restart", description="Restart the bot (Admin Only)")
async def restart_bot(interaction: discord.Interaction):
    user_id = interaction.user.id
    logging.info(f"[RESTART] User {interaction.user} (ID: {user_id}) ran /restart")
    if not is_admin_user(user_id):
        await interaction.response.send_message("❌ You are not authorized to restart the bot.", ephemeral=True)
        return
    await interaction.response.send_message("🔄 Restarting the bot...", ephemeral=True)
    try:
        import subprocess
        subprocess.Popen([sys.executable, script_path("restart.py")])
        await asyncio.sleep(2)
        await bot.close()
    except Exception as e:
        await interaction.followup.send(f"⚠️ Failed to restart: {str(e)}", ephemeral=True)

# ---------------------------- /shutdown COMMAND (ADMIN ONLY) ----------------------------
@bot.tree.command(name="shutdown", description="Shutdown the bot (Admin Only)")
async def shutdown_bot(interaction: discord.Interaction):
    user_id = interaction.user.id
    logging.info(f"[SHUTDOWN] User {interaction.user} (ID: {user_id}) ran /shutdown")
    if not is_admin_user(user_id):
        await interaction.response.send_message("❌ You are not authorized to shutdown the bot.", ephemeral=True)
        return
    await interaction.response.send_message("🛑 Shutting down the bot...", ephemeral=True)
    try:
        import subprocess
        subprocess.Popen([sys.executable, script_path("shutdown.py")])
        await asyncio.sleep(2)
        await bot.close()
    except Exception as e:
        await interaction.followup.send(f"⚠️ Failed to shutdown: {str(e)}", ephemeral=True)

# ---------------------------- /help COMMAND ----------------------------
# Helper: Build the main help embed listing all commands.
def get_main_help_embed(command_help: dict):
    embed = discord.Embed(
        title="Bot Help & Commands",
        description="Select a command from the dropdown below for more detailed help.",
        color=discord.Color.blue(),
        timestamp=datetime.now(ZoneInfo("America/New_York"))
    )
    for cmd, details in command_help.items():
        embed.add_field(name=f"/{cmd}", value=details["usage"], inline=False)
    embed.set_footer(text="Use the dropdown menu below to view details for each command.")
    return embed

# A dictionary containing help information for each command.
command_help = {
    # /start comes first because everything else is gated on it: without a
    # default ZIP and store list the other commands answer "run /start first",
    # and until now /help did not say so anywhere.
    "start": {
        "usage": "`/start zip_code:<5-digit ZIP>`",
        "description": (
            "Set up your account: stores your default ZIP and resolves your 8 nearest "
            "stores. Run this before anything else — `/iteminfo`, `/watch`, "
            "`/findstores` and `/checkstock` all need it."
        )
    },
    "checkstock": {
        "usage": "`/checkstock searchterm:<Item ID> [location:<ZIP or Store ID>]`",
        "description": (
            "Check an item's stock across your nearby stores. Uses your default ZIP "
            "from `/start` when you do not pass a location. Results arrive as a DM."
        )
    },
    "iteminfo": {
        "usage": "`/iteminfo searchterm:<Item ID> [state:<State>] [scanall:<yes/no>] [storeid:<Store ID>]`",
        "description": (
            "Retrieve detailed clearance item information. "
            "Use the `state` or `scanall` flags for a multi‑store CSV scan, or `storeid` for a single‑store scan (which shows an embed with a watchlist button). "
            "Additional filters are available for multi‑store scans."
        )
    },
    "getdeals": {
        "usage": "`/getdeals`",
        "description": (
            "Find clearance deals for a single store. Enter a 4-digit store ID to scan for clearance items. "
            "Rate limits vary based on your access tier."
        )
    },
    "findstores": {
        "usage": "`/findstores zip_code:<ZIP Code>`",
        "description": (
            "Locate the 8 closest Home Depot stores near the given ZIP code. "
            "Provides store IDs, addresses, phone numbers, and Google Maps links."
        )
    },
    "watch": {
        "usage": "`/watch itemid:<Item ID> stores:<Store ID1, Store ID2, ...>`",
        "description": "Add an item to your watchlist so you get notified about price drops."
    },
    "mywatchlist": {
        "usage": "`/mywatchlist`",
        "description": "Display all items and stores you are currently monitoring."
    },
    "removewatch": {
        "usage": "`/removewatch itemid:<Item ID> [store:<Store ID>]`",
        "description": "Remove an item (or a specific store entry) from your watchlist."
    },
    "clearwatch": {
        "usage": "`/clearwatch`",
        "description": "Clear your entire watchlist."
    },
    "about": {
        "usage": "`/about`",
        "description": (
            "Learn about the bot’s features, how it works, and details about the developer. "
            "This bot helps you find clearance deals, track price drops, and scan multiple stores."
        )
    },
    "limits": {
        "usage": "`/limits`",
        "description": "View your current command usage limits based on your access tier."
    }
}

# The select menu that lists all commands.
class HelpSelect(discord.ui.Select):
    def __init__(self, command_help: dict):
        options = []
        for cmd, details in command_help.items():
            options.append(discord.SelectOption(
                label=f"/{cmd}",
                description=details["description"][:95]  # Limit description length for the dropdown
            ))
        super().__init__(placeholder="Select a command for more details...", min_values=1, max_values=1, options=options)
        self.command_help = command_help

    async def callback(self, interaction: discord.Interaction):
        selected = self.values[0]  # e.g. "/iteminfo"
        cmd = selected.lstrip("/")
        details = self.command_help.get(cmd)
        if not details:
            return
        embed = discord.Embed(
            title=f"Help: /{cmd}",
            color=discord.Color.blue(),
            timestamp=datetime.now(ZoneInfo("America/New_York"))
        )
        embed.add_field(name="Usage", value=details["usage"], inline=False)
        embed.add_field(name="Description", value=details["description"], inline=False)
        embed.set_footer(text="Click 'Go Back' to return to the main menu.")
        await interaction.response.edit_message(embed=embed, view=HelpDetailView(self.command_help))

# The view for the main help menu.
class HelpMainView(discord.ui.View):
    def __init__(self, command_help: dict):
        super().__init__(timeout=120)
        self.add_item(HelpSelect(command_help))

# The view that appears on a detailed help page with a Back button.
class HelpDetailView(discord.ui.View):
    def __init__(self, command_help: dict):
        super().__init__(timeout=120)
        self.command_help = command_help

    @discord.ui.button(label="Go Back", style=discord.ButtonStyle.blurple)
    async def go_back(self, interaction: discord.Interaction, button: discord.ui.Button):
        embed = get_main_help_embed(self.command_help)
        await interaction.response.edit_message(embed=embed, view=HelpMainView(self.command_help))

# ---------------------------- /help COMMAND ----------------------------
@bot.tree.command(name="help", description="Displays detailed help information for all bot commands.")
async def help_command(interaction: discord.Interaction):
    logging.info(f"[HELP] User {interaction.user} (ID: {interaction.user.id}) ran /help")
    embed = get_main_help_embed(command_help)
    await interaction.response.send_message(embed=embed, view=HelpMainView(command_help), ephemeral=True)



# ─── /start COMMAND ───────────────────────────────────────────────────────

@bot.tree.command(
    name="start",
    description="Initialize your account: choose a default ZIP and store list."
)
@app_commands.describe(
    zip_code="Your 5-digit default ZIP code (used for /iteminfo and /checkstock)."
)
async def start(interaction: discord.Interaction, zip_code: str):
    user_id = str(interaction.user.id)

    # 1) ZIP must be exactly 5 digits
    if not re.fullmatch(r"\d{5}", zip_code):
        await interaction.response.send_message(
            "❌ ZIP code must be exactly 5 digits.", ephemeral=True
        )
        return

    conn = get_db()
    try:
        cur = conn.cursor()

        # 2) Refuse if the user already ran /start
        cur.execute("SELECT zip_code, stores_json FROM user_settings WHERE user_id = ?", (user_id,))
        row = cur.fetchone()
        if row:
            # Only a row that actually has stores counts as initialised. The
            # insert is committed before the store lookup runs, so any failure
            # after it -- and there was one, see the embed below -- left a row
            # with an empty store list that made every retry answer "already
            # initialized" while nothing worked.
            try:
                existing_stores = json.loads(row[1] or "[]")
            except (ValueError, TypeError):
                existing_stores = []
            if existing_stores:
                await interaction.response.send_message(
                    "ℹ️ You have already initialized your account.  To change your default ZIP, please contact an admin.",
                    ephemeral=True,
                )
                return
            cur.execute(
                "UPDATE user_settings SET zip_code = ?, zip_updated = CURRENT_TIMESTAMP WHERE user_id = ?",
                (zip_code, user_id),
            )
            conn.commit()
        else:
            cur.execute(
                "INSERT INTO user_settings(user_id, state, zip_code, stores_json, state_updated, zip_updated) "
                "VALUES (?, NULL, ?, ?, NULL, CURRENT_TIMESTAMP)",
                (user_id, zip_code, json.dumps([])),
            )
            conn.commit()

        # 4) Defer for the background store lookup
        await interaction.response.defer(ephemeral=True)

        # 5) Run find_stores.py to get nearest stores for that ZIP
        output_filename = make_runtime_file_path(
            prefix=f"store_search_output_{user_id}",
            suffix=".json",
            namespace="iteminfo",
        )
        find_result = await run_managed_subprocess_async(
            cmd=[sys.executable, script_path("find_stores.py"), user_id, zip_code, output_filename],
            timeout=90,
            cwd=BASE_DIR,
        )
        stderr = find_result.get("stderr", "")
        if find_result.get("returncode") != 0:
            cleanup_runtime_artifacts([output_filename])
            await interaction.followup.send(
                f"❌ Error while finding stores:\n```\n{stderr}\n```",
                ephemeral=True,
            )
            return

        # 6) If output file does not exist or is empty, complain
        if not os.path.exists(output_filename):
            await interaction.followup.send(
                "❌ No stores were found for that ZIP.  Please ensure your ZIP is valid.",
                ephemeral=True,
            )
            return

        # 7) Parse that JSON file and extract up to 8 store IDs
        try:
            with open(output_filename, "r") as f:
                data = json.load(f)
        finally:
            cleanup_runtime_artifacts([output_filename])

        stores = data.get("stores", [])
        if not stores:
            await interaction.followup.send(
                "❌ No nearby stores were returned by find_stores.py.  Please try again.",
                ephemeral=True,
            )
            return

        nearest_store_ids = [str(store["storeId"]) for store in stores[:8]]
        # Keep the names too: "Store ID: 1254" tells the user nothing about
        # where it is, and the lookup already returned the address.
        nearest_store_info = []
        for store in stores[:8]:
            addr = (store.get("address") or {})
            nearest_store_info.append({
                "id": str(store.get("storeId", "")),
                "name": store.get("name") or "",
                "city": addr.get("city") or "",
                "state": addr.get("state") or "",
            })

        # 8) Write those 8 store IDs back into stores_json
        cur.execute(
            "UPDATE user_settings SET stores_json = ?, zip_updated = CURRENT_TIMESTAMP WHERE user_id = ?",
            (json.dumps(nearest_store_ids), user_id),
        )
        conn.commit()

        # 9) Send a confirmation embed listing the 8 store IDs found
        embed = discord.Embed(
            title="✅ Account Initialized",
            description=f"Your default ZIP is now set to **{zip_code}**.\n"
                        "I found the following 8 Home Depot stores near you:",
            color=discord.Color.green(),
        )
        # One field with every store rather than eight fields. add_field
        # without a value raises HTTPException 50035 -- which is what made
        # /start fail after it had already written the user's row, so the
        # account existed with no stores and could never be set up again.
        embed.add_field(
            name="Nearby stores",
            value="\n".join(
                f"`{s['id']}` — {s['name']}" + (f", {s['city']}, {s['state']}" if s["city"] else "")
                for s in nearest_store_info
            ) or "none found",
            inline=False,
        )

        await interaction.followup.send(embed=embed, ephemeral=True)
    finally:
        conn.close()



# ---------------------------- /about COMMAND ----------------------------
@bot.tree.command(name="about", description="Displays information about the bot and its developer.")
async def about_command(interaction: discord.Interaction):
    logging.info(f"[ABOUT] User {interaction.user} (ID: {interaction.user.id}) ran /about")
    embed = discord.Embed(
        title="🔎 Home Depot Clearance Bot",
        description=(
            "This bot helps you find clearance deals, track price drops, and scan multiple stores for discounts.\n\n"
            "• Get notified when prices drop!\n"
            "• Find deals near you!\n"
            "• Scan stores for hidden discounts!"
        ),
        color=discord.Color.gold(),
    )
    embed.add_field(
        name="🛠 Features",
        value="• Real-time clearance scanning\n• Multi-store & state-wide scans\n• Price drop notifications\n• Auto-deals system",
        inline=False
    )
    repo_url = os.getenv("GITHUB_REPO_URL", "https://github.com/fruvs/hd-clearance-bot")
    support_url = os.getenv("SUPPORT_SERVER_URL", "").strip()
    links = [f"[GitHub Repo]({repo_url})"]
    if support_url:
        links.insert(0, f"[Support Server]({support_url})")
    embed.add_field(
        name="🔗 Useful Links",
        value="\n".join(links),
        inline=True
    )
    embed.add_field(name="👤 Developer", value=os.getenv("BOT_DEVELOPER_NAME", "fruvs"), inline=True)
    embed.set_footer(text="Thank you for using the bot! 🚀")
    await interaction.response.send_message(embed=embed, ephemeral=True)

# ---------------------------- /post COMMAND (ADMIN ONLY) ----------------------------
@bot.tree.command(name="post", description="Retrieve item details and statistics (Admin Only).")
@app_commands.describe(item="The numeric item ID to analyze.")
async def post_item(interaction: discord.Interaction, item: str):
    async def _send_post_reply(*, content: str = None, embed: discord.Embed = None, ephemeral: bool = False):
        try:
            return await interaction.followup.send(content=content, embed=embed, ephemeral=ephemeral)
        except discord.NotFound:
            # Interaction token expired; fall back to channel send so command never ends silently.
            try:
                if interaction.channel:
                    fallback = content or "⚠️ /post finished, but the interaction token expired before reply."
                    return await interaction.channel.send(f"<@{interaction.user.id}> {fallback}", embed=embed)
            except Exception:
                pass
        except Exception:
            pass
        return None

    if not is_admin_user(interaction.user.id):
        await interaction.response.send_message("❌ You are not authorized to use this command.", ephemeral=True)
        return
    if not item.isdigit():
        await interaction.response.send_message("❌ Item ID must be numeric.", ephemeral=True)
        return
    logging.info(f"[POST] Admin {interaction.user} (ID: {interaction.user.id}) ran /post with item={item}")
    await interaction.response.defer()
    await _send_post_reply(content=f"⏳ Running global scan for item `{item}`...")

    desired_browsers = int(
        os.getenv(
            "POST_SCANALL_DESIRED_BROWSERS",
            str(ITEMINFO_HEAVY_DESIRED_BROWSERS),
        )
    )
    desired_browsers = max(2, desired_browsers)
    post_batch_size = max(1, int(os.getenv("POST_SCANALL_BROWSER_BATCH_SIZE", "10")))
    post_batch_delay = max(0.0, float(os.getenv("POST_SCANALL_BROWSER_BATCH_DELAY", "0.8")))
    post_batch_jitter = max(0.0, float(os.getenv("POST_SCANALL_BROWSER_BATCH_JITTER", "0.4")))
    user_id = "embed"
    output_file = make_runtime_file_path(prefix=f"clearance_items_{user_id}", suffix=".jsonl", namespace="post")
    summary_file = make_runtime_file_path(prefix=f"clearance_items_{user_id}.summary", suffix=".json", namespace="post")
    failed_pairs_file = make_runtime_file_path(prefix=f"clearance_items_{user_id}.failed_pairs", suffix=".json", namespace="post")
    command_args = [
        sys.executable, ITEMSEARCH_SCRIPT,
        "--item", item,
        "--scan-all",
        "--user-id", user_id,
        "--out", output_file,
        "--summary-out", summary_file,
        "--failed-pairs-out", failed_pairs_file,
    ]
    force_post_browser = (
        os.getenv("POST_FORCE_BROWSER", "0").strip().lower()
        in {"1", "true", "yes", "on"}
    )
    if force_post_browser:
        command_args.extend([
            "--browser",
            "--multi-browser", str(desired_browsers),
            "--browser-batch-size", str(post_batch_size),
            "--browser-batch-delay", str(post_batch_delay),
            "--browser-batch-jitter", str(post_batch_jitter),
        ])
    stdout, stderr = await run_script_async(
        command_args,
        timeout=POST_SCANALL_TIMEOUT_SECS,
        user_id=user_id,
        priority="interactive",
        cwd=BASE_DIR,
        requested_browsers=desired_browsers if "--browser" in command_args else 0,
    )
    if stderr:
        logging.warning("[POST] itemsearch.py stderr:\n%s", stderr)
        logging.warning("[POST] stderr for item=%s: %s", item, stderr[:1200])
    if stdout:
        logging.info("[POST] stdout for item=%s: %s", item, stdout[:1200])

    post_browser_fallback_enabled = (
        os.getenv("ITEMINFO_BROWSER_FALLBACK", "1").strip().lower()
        in {"1", "true", "yes", "on"}
    )
    post_failed_pairs = _scanner_failed_pair_count(failed_pairs_file)
    if post_browser_fallback_enabled and "--browser" not in command_args and post_failed_pairs > 0:
        fallback_output_file = make_runtime_file_path(
            prefix=f"clearance_items_{user_id}.browser_fallback",
            suffix=".jsonl",
            namespace="post",
        )
        fallback_summary_file = make_runtime_file_path(
            prefix=f"clearance_items_{user_id}.browser_fallback.summary",
            suffix=".json",
            namespace="post",
        )
        fallback_failed_pairs_file = make_runtime_file_path(
            prefix=f"clearance_items_{user_id}.browser_fallback.failed_pairs",
            suffix=".json",
            namespace="post",
        )
        fallback_cmd = [
            sys.executable, ITEMSEARCH_SCRIPT,
            "--item", item,
            "--scan-all",
            "--user-id", f"{user_id}.browser_fallback",
            "--out", fallback_output_file,
            "--summary-out", fallback_summary_file,
            "--failed-pairs-out", fallback_failed_pairs_file,
            "--pairs-file", failed_pairs_file,
            "--browser",
            "--multi-browser", str(desired_browsers),
            "--browser-batch-size", str(post_batch_size),
            "--browser-batch-delay", str(post_batch_delay),
            "--browser-batch-jitter", str(post_batch_jitter),
        ]
        logging.warning(
            "[POST] API pass left %s pair(s) unresolved; running browser fallback for failed pairs only",
            post_failed_pairs,
        )
        fb_stdout, fb_stderr = await run_script_async(
            fallback_cmd,
            timeout=POST_SCANALL_TIMEOUT_SECS,
            user_id=user_id,
            priority="interactive",
            cwd=BASE_DIR,
            requested_browsers=desired_browsers,
        )
        if fb_stdout:
            logging.info("[POST] browser fallback stdout for item=%s: %s", item, fb_stdout[:1200])
        if fb_stderr:
            logging.warning("[POST] browser fallback stderr for item=%s: %s", item, fb_stderr[:1200])
        appended = _append_jsonl_unique(output_file, fallback_output_file)
        logging.info("[POST] browser fallback appended %s recovered record(s)", appended)
        cleanup_runtime_artifacts([fallback_output_file, fallback_summary_file, fallback_failed_pairs_file])

    for _ in range(30):
        if os.path.exists(output_file) and os.path.getsize(output_file) > 0:
            break
        await asyncio.sleep(1)
    else:
        cleanup_runtime_artifacts([output_file, summary_file, failed_pairs_file])
        err_hint = (
            "❌ The script did not generate valid output."
            f"\nRequested browsers: `{desired_browsers if '--browser' in command_args else 0}`"
            f"\nLast stderr: `{(stderr or 'N/A')[:300]}`"
        )
        await _send_post_reply(content=err_hint, ephemeral=True)
        return
    with open(output_file, "r") as f:
        lines = f.readlines()
    if not lines:
        await _send_post_reply(content="❌ No data found for this item.", ephemeral=True)
        cleanup_runtime_artifacts([output_file, summary_file, failed_pairs_file])
        return
 # Initialize lists for statistical calculations
    retail_prices = []    # For MSRP calculation; only numeric valid values
    clearance_prices = [] # For clearance price; convert "Potential Penny" to 0.01
    store_prices = []     # Could be the same as valid retail prices
    store_inventory = []  # Inventory values
    clearance_count = 0
    total_stores = 0
    store_ids_seen: set[str] = set()
    clearance_store_ids: set[str] = set()
    instock_store_ids: set[str] = set()
    last_data = None

    # Process each JSON line from the output file
    for line in lines:
        try:
            data = json.loads(line)
            last_data = data
            total_stores += 1
            sid = str(data.get("storeId", "")).strip()
            if sid:
                store_ids_seen.add(sid)

            # Process the retail price (MSRP) from the "value" field.
            # Only add if it's numeric. If it's "Potential Penny", skip it.
            value_raw = data.get("value", "0")
            try:
                # Try converting value to float. If it fails, it might be "Potential Penny".
                retail_val = float(value_raw)
                retail_prices.append(retail_val)
                store_prices.append(retail_val)
            except Exception:
                # If it's not convertible, skip for MSRP
                pass

            # Process clearance value.
            # If clearanceValue is "Potential Penny" (case insensitive), treat as 0.01.
            clearance_raw = data.get("clearanceValue")
            if clearance_raw is not None:
                if isinstance(clearance_raw, str) and clearance_raw.lower() == "potential penny":
                    clearance_val = 0.01
                else:
                    clearance_val = float(clearance_raw)
                clearance_prices.append(clearance_val)
                if clearance_val > 0:
                    clearance_count += 1
                    if sid:
                        clearance_store_ids.add(sid)
            # Process inventory – try to convert to float; if not, treat as 0.
            inventory_raw = data.get("inStoreStock", "0")
            try:
                inventory_val = float(inventory_raw)
            except Exception:
                inventory_val = 0
            store_inventory.append(inventory_val)
            if inventory_val > 0 and sid:
                instock_store_ids.add(sid)
        except Exception:
            continue

    if total_stores == 0 or last_data is None:
        await interaction.followup.send("❌ No valid item records found in script output.", ephemeral=True)
        cleanup_runtime_artifacts([output_file, summary_file, failed_pairs_file])
        return

    data = last_data

    # Now, determine MSRP as the highest valid retail price
    msrp = max(retail_prices) if retail_prices else 0

    # Determine "Buy As Low As" as the lowest clearance price (after conversion)
    buy_as_low_as = min(clearance_prices) if clearance_prices else 0

    # Calculate discount percentage based on these values
    discount_percent = round(((msrp - buy_as_low_as) / msrp) * 100) if msrp > 0 else 0

    # Calculate additional store-level metrics across all known stores.
    # /post runs with --scan-all, so this gives true global coverage stats.
    total_known_stores = 0
    try:
        if not STORES_BY_STATE:
            _load_store_cache()
        total_known_stores = sum(len(lst) for lst in (STORES_BY_STATE or {}).values())
    except Exception:
        total_known_stores = 0
    if total_known_stores <= 0:
        total_known_stores = max(total_stores, len(store_ids_seen))

    found_in_stores = len(store_ids_seen) if store_ids_seen else total_stores
    found_in_stores_pct = round((found_in_stores / total_known_stores) * 100, 2) if total_known_stores > 0 else 0
    store_clearance = len(clearance_store_ids) if clearance_store_ids else clearance_count
    store_clearance_pct = round((store_clearance / total_known_stores) * 100, 2) if total_known_stores > 0 else 0
    instock_stores = len(instock_store_ids) if instock_store_ids else sum(1 for inv in store_inventory if inv > 0)

    # Helper functions for statistics (using store_prices and clearance_prices)
    def safe_min(lst):
        cleaned = [float(x) for x in lst if isinstance(x, (int, float))]
        return round(min(cleaned), 2) if cleaned else 0

    def safe_avg(lst):
        cleaned = [float(x) for x in lst if isinstance(x, (int, float))]
        return round(sum(cleaned) / len(cleaned), 2) if cleaned else 0

    def safe_median(lst):
        cleaned = sorted([float(x) for x in lst if isinstance(x, (int, float))])
        n = len(cleaned)
        if n == 0:
            return 0
        if n % 2 == 1:
            return round(cleaned[n // 2], 2)
        else:
            return round((cleaned[n // 2 - 1] + cleaned[n // 2]) / 2, 2)

    def safe_mode(lst):
        cleaned = [float(x) for x in lst if isinstance(x, (int, float))]
        if not cleaned:
            return 0
        try:
            return round(statistics.mode(cleaned), 2)
        except statistics.StatisticsError:
            return "No mode"

    def safe_max(lst):
        cleaned = [float(x) for x in lst if isinstance(x, (int, float))]
        return round(max(cleaned), 2) if cleaned else 0

    pricing_stats = {
        "average": safe_avg(store_prices),
        "median": safe_median(store_prices),
        "mode": safe_mode(store_prices),
        "lowest": safe_min(store_prices),
        "highest": safe_max(store_prices),
    }

    clearance_stats = {
        "average": safe_avg(clearance_prices),
        "median": safe_median(clearance_prices),
        "mode": safe_mode(clearance_prices),
        "lowest": safe_min(clearance_prices),
        "highest": safe_max(clearance_prices),
    }

    inventory_stats = {
        "average": safe_avg(store_inventory),
        "median": safe_median(store_inventory),
        "lowest": safe_min(store_inventory),
        "highest": safe_max(store_inventory),
    }

    # Build the embed with the calculated values.
    embed = discord.Embed(
        title=f"[{data.get('brandName', 'Unknown')}] {data.get('productLabel', 'Unknown Item')}",
        url=data.get("itemUrl", "#"),
        color=discord.Color.orange(),
    )
    if data.get("imageUrl"):
        embed.set_thumbnail(url=data.get("imageUrl"))

    embed.add_field(name="MSRP", value=f"${msrp:.2f}", inline=True)
    embed.add_field(name="Buy As Low As", value=f"${buy_as_low_as:.2f}", inline=True)
    embed.add_field(name="Discount", value=f"{discount_percent}% off", inline=True)
    embed.add_field(name="Item ID", value=data.get("itemId", "N/A"), inline=True)
    embed.add_field(name="Store Sku", value=data.get("storeSKU", "N/A"), inline=True)
    embed.add_field(name="Model Number", value=data.get("modelNumber", "N/A"), inline=True)
    embed.add_field(name="UPC", value=data.get("upc", "N/A"), inline=True)
    embed.add_field(name="Total Stores", value=f"{total_known_stores}", inline=True)
    embed.add_field(name="Found in Stores", value=f"{found_in_stores}", inline=True)
    embed.add_field(name="Found in Stores %", value=f"{found_in_stores_pct}%", inline=True)
    embed.add_field(name="Store Clearance", value=f"{store_clearance}", inline=True)
    embed.add_field(name="Store Clearance %", value=f"{store_clearance_pct}%", inline=True)
    embed.add_field(name="Instock Stores", value=f"{instock_stores}", inline=True)

    embed.add_field(name="Inventory Stats", value=(
        f"Average: {inventory_stats['average']}\n"
        f"Median: {inventory_stats['median']}\n"
        f"Lowest: {inventory_stats['lowest']}\n"
        f"Highest: {inventory_stats['highest']}"
    ), inline=False)

    embed.add_field(name="Pricing Stats", value=(
        f"Average: ${pricing_stats['average']:.2f}\n"
        f"Mode: ${pricing_stats['mode']}\n"
        f"Lowest: ${pricing_stats['lowest']:.2f}\n"
        f"Highest: ${pricing_stats['highest']:.2f}"
    ), inline=False)

    embed.add_field(name="Clearance Stats", value=(
        f"Average: ${clearance_stats['average']:.2f}\n"
        f"Median: ${clearance_stats['median']:.2f}\n"
        f"Mode: ${clearance_stats['mode']}\n"
        f"Lowest: ${clearance_stats['lowest']:.2f}\n"
        f"Highest: ${clearance_stats['highest']:.2f}"
    ), inline=False)

    await _send_post_reply(embed=embed)
    cleanup_runtime_artifacts([output_file, summary_file, failed_pairs_file])

# ---------------------------- /checkstock COMMAND ----------------------------
@bot.tree.command(name="checkstock", description="Check an item's stock across nearby stores.")
@app_commands.describe(
    searchterm="The item ID of an item.",
    location="A ZIP code or a Store ID to locate nearby stores. (Optional if you have a default ZIP set.)"
)
@require_access
@ensure_started
async def checkstock(interaction: discord.Interaction, searchterm: str, location: str = None):
    # 1) Acknowledge immediately so Discord won't time out
    await interaction.response.defer(ephemeral=False)
    user_id = str(interaction.user.id)

    # Normalize: allow digits with dashes (e.g., 102-100-1009 -> 1021001009)
    clean_searchterm = searchterm.replace("-", "").strip()
    # 2) Validate the search term
    if not clean_searchterm.isdigit():
        return await interaction.followup.send("❌ Item ID must be numeric (digits and optional dashes).", ephemeral=True)

    # Charged after validation: a typo should not cost someone a scan.
    if not await _claim_scan_slot(interaction, "checkstock"):
        return

    # 3) Figure out which ZIP to use
    if not location:
        conn = get_db()
        cur = conn.cursor()
        cur.execute("SELECT zip_code FROM user_settings WHERE user_id = ?", (user_id,))
        row = cur.fetchone()
        conn.close()
        if not row or not row["zip_code"]:
            return await interaction.followup.send(
                "❌ You have no default ZIP set. Please run `/start` first or provide a location.", ephemeral=True
            )
        actual_zip = row["zip_code"]
    else:
        # if it's a 4-digit store ID, look up its ZIP. If 5 digits, use directly. Otherwise pass through.
        if location.isdigit() and len(location) == 4:
            try:
                states_json = get_stores_by_state()
                if not states_json:
                    raise RuntimeError(f"store list unavailable ({STORES_JSON_PATH})")
            except Exception as e:
                return await interaction.followup.send(f"❌ Error loading store data: {e}", ephemeral=True)
            store_zip = None
            for lst in states_json.values():
                for s in lst:
                    if str(s.get("storeId")) == location:
                        store_zip = s.get("zipCode")
                        break
                if store_zip:
                    break
            if not store_zip:
                return await interaction.followup.send(
                    f"❌ Could not find ZIP code for store ID `{location}`.", ephemeral=True
                )
            actual_zip = store_zip
        elif location.isdigit() and len(location) == 5:
            actual_zip = location
        else:
            actual_zip = location  # e.g. city/state or unusual code

    # 4) Spawn find_stores.py
    store_json = make_runtime_file_path(
        prefix=f"store_search_output_{user_id}",
        suffix=".json",
        namespace="iteminfo",
    )
    find_result = await run_managed_subprocess_async(
        cmd=[sys.executable, script_path("find_stores.py"), user_id, actual_zip, store_json],
        timeout=90,
        cwd=BASE_DIR,
    )
    stderr = find_result.get("stderr", "")
    if find_result.get("returncode") != 0:
        cleanup_runtime_artifacts([store_json])
        return await interaction.followup.send(
            f"❌ Error finding stores:\n```\n{stderr}\n```", ephemeral=True
        )

    # 5) Load its output
    try:
        with open(store_json) as f:
            store_data = json.load(f)
    except Exception as e:
        return await interaction.followup.send(f"❌ Could not load store data: {e}", ephemeral=True)
    finally:
        try: os.remove(store_json)
        except: pass

    stores_list = store_data.get("stores", [])
    if not stores_list:
        return await interaction.followup.send("❌ No nearby stores found.", ephemeral=True)

    # 6) Build a map for metadata
    store_meta = { str(s["storeId"]): s for s in stores_list }
    final_store_ids = [ str(s["storeId"]) for s in stores_list ][:8]

    # 7) Fire off itemsearch.py for each store in parallel
    async def process_store(store_id: str):
        uid = f"{user_id}-{store_id}-{clean_searchterm}"
        out_file = make_runtime_file_path(
            prefix=f"clearance_items_{uid}",
            suffix=".jsonl",
            namespace="iteminfo",
        )
        cmd = [
            sys.executable, ITEMSEARCH_SCRIPT,
            "--item", clean_searchterm,
            "--storeid", store_id,
            "--user-id", uid,
            "--out", out_file,
        ]
        _, _ = await run_scanner(
            cmd,
            user_id=user_id,
            priority="interactive",
            cwd=BASE_DIR,
        )
        file_state = _classify_scanner_output_file(out_file)
        if file_state != "present":
            cleanup_runtime_artifacts([out_file])
            return None
        try:
            with open(out_file) as f:
                lines = f.readlines()
            cleanup_runtime_artifacts([out_file])
            return json.loads(lines[-1]) if lines else None
        except Exception:
            cleanup_runtime_artifacts([out_file])
            return None

    tasks = [ process_store(sid) for sid in final_store_ids ]
    raw_results = await asyncio.gather(*tasks)
    results = [ r for r in raw_results if r ]

    if not results:
        return await interaction.followup.send(
            "❌ No item data found for any of the nearby stores.", ephemeral=True
        )

    # 8) Construct the embed
    first = results[0]
    embed = Embed(
        title=f"{first.get('brandName','Unknown')} – {first.get('productLabel','Product')}",
        url=first.get("itemUrl","#"),
        color=Color.orange()
    )
    if first.get("imageUrl"):
        embed.set_thumbnail(url=first["imageUrl"])

    for data in results:
        sid = str(data.get("storeId","N/A"))
        meta = store_meta.get(sid,{})
        city = meta.get("address",{}).get("city","")
        state = meta.get("address",{}).get("state","")
        heading = f"{sid} – {city}, {state}".strip(", ")
        # address link
        addr = meta.get("address",{})
        full = f"{addr.get('street','')}, {addr.get('city','')}, {addr.get('state','')}, {addr.get('postalCode','')}"
        maps = f"https://www.google.com/maps/search/?api=1&query={urllib.parse.quote(full)}"
        address_line = f"[{full}]({maps})"
        phone = meta.get("phone","N/A")
        price = fmt_price(data.get("value","N/A"))
        clr = data.get("clearanceValue","N/A")
        if isinstance(clr,(int,float)): clr = fmt_price(clr)
        pct = ""
        try:
            orig = float(data.get("value",0))
            cval = float(data.get("clearanceValue",0))
            off = int(round((orig-cval)/orig*100)) if orig else 0
            pct = f"{off}% off {'🟢' if off>0 else '🔴'}"
        except (ValueError, TypeError, ZeroDivisionError):
            pct="N/A"
        inv = data.get("inStoreStock","N/A")
        inv_disp = "❌" if (isinstance(inv,str) and inv.lower() in {"out of stock","0"}) else str(inv)
        dist = meta.get("distance")
        dist_line = f"{round(float(dist),2)} miles away" if dist else ""
        lines = [
            f"**{address_line}**",
            f"**Phone:** {phone}",
            f"**Price:** {price}",
            f"**Inventory:** {inv_disp}",
            f"**Discount:** {pct}"
        ]
        if dist_line: lines.append(f"📍 {dist_line}")
        embed.add_field(name=heading, value="\n".join(lines), inline=False)

    embed.add_field(name="Item ID", value=clean_searchterm, inline=True)
    embed.add_field(name="Search Key", value=actual_zip, inline=True)

    # 9) Define the Monitor button view
    class MonitorAllView(discord.ui.View):
        def __init__(self, results_list: list[dict], user_id: str):
            super().__init__(timeout=None)
            self.results_list = results_list
            self.user_id = user_id

        @discord.ui.button(label="🔔 Monitor", style=discord.ButtonStyle.primary, custom_id="monitor_all_stores")
        async def monitor_button(self, interaction: discord.Interaction, button: discord.ui.Button):
            # only the original invoker may click
            if str(interaction.user.id) != self.user_id:
                return await interaction.response.send_message(
                    "❌ You cannot use this button.", ephemeral=True
                )

            db = get_db()
            cur = db.cursor()
            added = 0

            for d in self.results_list:
                sid = str(d.get("storeId"))
                # skip OOS
                try:
                    if int(d.get("inStoreStock") or 0) <= 0:
                        continue
                except (ValueError, TypeError):
                    continue

                item = str(d.get("itemId"))
                cur.execute(
                    "SELECT 1 FROM watchlist WHERE user_id=? AND item_id=? AND store_id=?",
                    (self.user_id, item, sid)
                )
                if cur.fetchone():
                    continue

                # insert all your fields
                cur.execute("""
                    INSERT OR IGNORE INTO watchlist (
                      user_id, item_id, store_id,
                      brand_name, product_label, item_url, image_url, upc,
                      store_zip_code, original_price, dollar_off, percentage_off,
                      clearance_price, in_store_stock,
                      aisle, bay, location_desc, last_notified
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (
                    self.user_id,
                    item,
                    sid,
                    d.get("brandName",""),
                    d.get("productLabel",""),
                    d.get("itemUrl",""),
                    d.get("imageUrl",""),
                    d.get("upc",""),
                    d.get("storeZipCode",""),
                    d.get("value",0),
                    d.get("dollarOff",0),
                    d.get("percentageOff",0),
                    d.get("clearanceValue",0),
                    d.get("inStoreStock",0),
                    d.get("AisleBay",{}).get("Aisle",""),
                    d.get("AisleBay",{}).get("Bay",""),
                    d.get("AisleBay",{}).get("Location Description",""),
                    datetime.utcnow().isoformat()
                ))
                added += 1

            db.commit()
            db.close()

            await interaction.response.send_message(
                f"✅ Added {added} store(s) to your watchlist for item `{clean_searchterm}`.",
                ephemeral=True
            )
            button.disabled = True
            await interaction.message.edit(view=self)

    view = MonitorAllView(results, user_id)
    await interaction.followup.send(embed=embed, view=view, ephemeral=False)

# ---------------------------- /limits COMMAND ----------------------------
@bot.tree.command(name="limits", description="Show your remaining usage limits for commands.")
async def limits(interaction: discord.Interaction):
    user_id = str(interaction.user.id)
    now = datetime.now(ZoneInfo("America/New_York"))
    
    tier = get_user_tier(interaction)
    infinite_scans = runtime_infinite_scans_enabled()
    
    if tier == "admin":
        getdeals_limit = "Unlimited"
    elif tier == "national":
        getdeals_limit = National_GETDEALS_WEEKLY_LIMIT if National_GETDEALS_WEEKLY_LIMIT != -1 else "Unlimited"
    elif tier == "state":
        getdeals_limit = state_GETDEALS_WEEKLY_LIMIT if state_GETDEALS_WEEKLY_LIMIT != -1 else "Unlimited"
    elif tier == "unlimited":
        getdeals_limit = "Unlimited"
    else:
        getdeals_limit = Basic_GETDEALS_WEEKLY_LIMIT if Basic_GETDEALS_WEEKLY_LIMIT != -1 else "Unlimited"
        
    current_week = get_current_week_start()
    getdeals_usage = usage_getdeals.get(user_id, {"week_start": current_week, "count": 0})
    getdeals_used = getdeals_usage.get("count", 0)
    
    if tier == "admin" or infinite_scans:
        state_limit = "Unlimited"
        scanall_limit = "Unlimited"
        cooldown_display = 0
    elif tier == "national":
        n_cooldown, n_state_limit, n_scanall_limit = runtime_iteminfo_limits_for_tier("national")
        state_limit = n_state_limit if n_state_limit != -1 else "Unlimited"
        scanall_limit = n_scanall_limit if n_scanall_limit != -1 else "Unlimited"
        cooldown_display = n_cooldown
    elif tier == "state":
        s_cooldown, s_state_limit, s_scanall_limit = runtime_iteminfo_limits_for_tier("state")
        state_limit = s_state_limit if s_state_limit != -1 else "Unlimited"
        scanall_limit = s_scanall_limit if s_scanall_limit != -1 else "Unlimited"
        cooldown_display = s_cooldown
    elif tier == "unlimited":
        state_limit = "Unlimited"
        scanall_limit = "Unlimited"
        cooldown_display = 0
    else:
        b_cooldown, b_state_limit, b_scanall_limit = runtime_iteminfo_limits_for_tier("basic")
        state_limit = b_state_limit if b_state_limit != -1 else "Unlimited"
        scanall_limit = b_scanall_limit if b_scanall_limit != -1 else "Unlimited"
        cooldown_display = b_cooldown
    
    iteminfo_usage = usage_iteminfo_flags.get(user_id, {"week_start": current_week, "state": 0, "scanall": 0})
    iteminfo_state_used = iteminfo_usage.get("state", 0)
    iteminfo_scanall_used = iteminfo_usage.get("scanall", 0)
    
    cooldown_remaining = 0
    if user_id in iteminfo_last_command and cooldown_display:
        elapsed = (now - iteminfo_last_command[user_id]).total_seconds()
        if elapsed < cooldown_display:
            cooldown_remaining = int(cooldown_display - elapsed)
    
    embed = discord.Embed(
        title="Your Command Usage Limits",
        color=discord.Color.green(),
        timestamp = datetime.now(ZoneInfo("America/New_York"))
    )
    embed.add_field(name="/getdeals", value=f"Used: {getdeals_used}/{getdeals_limit}", inline=False)
    embed.add_field(name="/iteminfo (state flag)", value=f"Used: {iteminfo_state_used}/{state_limit}", inline=False)
    embed.add_field(name="/iteminfo (scanall flag)", value=f"Used: {iteminfo_scanall_used}/{scanall_limit}", inline=False)

    # Store scans: /checkstock, /watch and the Check Stock / Monitor buttons.
    # Shown because a limit nobody can see reads as the bot being broken.
    if tier in ("admin", "unlimited") or infinite_scans:
        embed.add_field(
            name="Store scans",
            value="Unlimited (/checkstock, /watch, and the deal buttons)",
            inline=False,
        )
    else:
        for label, action in (
            ("/checkstock + Check Stock button", "checkstock"),
            ("/watch + Monitor button", "watch"),
        ):
            action_limits = _scan_rate_limiter.limits_for(action)
            used_hour, used_day = await asyncio.to_thread(
                _scan_rate_limiter.usage, user_id, action
            )
            embed.add_field(
                name=label,
                value=(
                    f"Used: {used_hour}/{action_limits.per_hour} this hour, "
                    f"{used_day}/{action_limits.per_day} today\n"
                    f"One scan every {action_limits.cooldown_secs}s"
                ),
                inline=False,
            )
    embed.add_field(
        name="Scan-All Status",
        value=("Enabled" if runtime_scanall_enabled() else "Disabled"),
        inline=False,
    )
    if cooldown_remaining > 0:
        embed.add_field(name="/iteminfo Cooldown", value=f"Available in: {cooldown_remaining} second(s)", inline=False)
    else:
        embed.add_field(name="/iteminfo Cooldown", value="Available", inline=False)
    await interaction.response.send_message(embed=embed, ephemeral=True)

# ---------------------------- MODAL FOR /getdeals ----------------------------
class GetDealsModal(discord.ui.Modal, title="Get Clearance Deals"):
    store_input = discord.ui.TextInput(
        label="Store ID (4 digits)",
        style=TextStyle.short,
        placeholder="Enter a single store ID (e.g. 1234)",
        required=True,
        min_length=4,
        max_length=4
    )

    async def on_submit(self, interaction: discord.Interaction):
        user_id = str(interaction.user.id)

        # Check if this user already has a pending getdeals request.
        if interaction.user.id in active_getdeals:
            await interaction.response.send_message(
                "❌ You already have a pending clearance request. Please wait for your current request to be processed before submitting another.",
                ephemeral=True
            )
            return

        store_id = (self.store_input.value or "").strip()

        # Validate store ID is 4 digits
        if not store_id.isdigit() or len(store_id) != 4:
            await interaction.response.send_message(
                "❌ Please enter a valid 4-digit store ID.",
                ephemeral=True
            )
            return

        if pending_requests.full():
            await interaction.response.send_message(
                "⚠️ The /getdeals queue is currently full. Please try again shortly.",
                ephemeral=True,
            )
            return

        tier = get_user_tier(interaction)
        weekly_limit = _getdeals_weekly_limit_for_tier(tier)
        if tier == "none":
            await interaction.response.send_message(
                "❌ You do not have access.",
                ephemeral=True,
            )
            return
        current_usage = int(_current_getdeals_usage(user_id).get("count", 0))
        if weekly_limit != -1 and current_usage >= weekly_limit:
            await interaction.response.send_message(
                f"❌ You have reached your weekly /getdeals limit ({weekly_limit}).",
                ephemeral=True,
            )
            return

        log_user_activity_event(
            source="bot",
            action="getdeals_requested",
            user_id=user_id,
            username=str(interaction.user),
            guild_id=str(interaction.guild_id or ""),
            details={"store_id": store_id},
        )

        try:
            await interaction.response.defer(ephemeral=True)
        except discord.NotFound:
            logging.warning("GetDealsModal: interaction expired before defer for user=%s", interaction.user.id)
            return

        # Pass single store ID (storeids_value is now empty since we only support single store)
        try:
            pending_requests.put_nowait((interaction, store_id, ""))
        except asyncio.QueueFull:
            await safe_followup_send(
                interaction,
                content="⚠️ The /getdeals queue just filled up. Please try again shortly.",
                ephemeral=True,
            )
            return

        # Mark this user as having an active request only after enqueue succeeds.
        active_getdeals.add(interaction.user.id)
        logging.info(f"📤 GetDealsModal: user={interaction.user.id} store={store_id} - added to queue")

        await safe_followup_send(
            interaction,
            content="⏳ Your clearance request has been added to the queue. Please wait...",
            ephemeral=True,
        )
        logging.info(f"📤 GetDealsModal: request added to queue, queue size={pending_requests.qsize()}")


# ---------------------------- /getdeals COMMAND ----------------------------
GENERIC_GETDEALS_ERROR = "Something went wrong. Try again later."


@bot.tree.command(name="getdeals", description="Fetch clearance deals for a single store.")
async def get_deals(interaction: discord.Interaction):
    try:
        if interaction.response.is_done():
            await safe_followup_send(
                interaction,
                content=f"⚠️ {GENERIC_GETDEALS_ERROR}",
                ephemeral=True,
            )
            return
        await interaction.response.send_modal(GetDealsModal())
    except discord.NotFound:
        # Usually means the interaction token expired (error 10062) before Discord accepted the modal.
        logging.warning("get_deals: interaction expired before send_modal (10062)")

async def queue_processor():
    logging.info("🔄 queue_processor started and waiting for requests...")
    while True:
        interaction, primary, storeids = await pending_requests.get()
        logging.info(f"📥 queue_processor received request: store={primary}, user={interaction.user.id}")
        try:
            try:
                await interaction.followup.send("🚀 Your clearance request is now being processed...", ephemeral=True)
            except Exception as notify_exc:
                logging.warning("queue_processor: could not send processing notice: %s", notify_exc)
            await process_get_deals(interaction, primary, storeids)
        except Exception as e:
            logging.exception(f"⚠️ Error in queued request: {e}")
            try:
                await safe_followup_send(
                    interaction,
                    content=f"❌ {GENERIC_GETDEALS_ERROR}",
                    ephemeral=True
                )
            except Exception:
                logging.warning("queue_processor: failed to send error followup for user=%s", interaction.user.id)
            logging.exception("Error in queued getdeals request")
        finally:
            # Remove the user from active requests regardless of success or error.
            active_getdeals.discard(interaction.user.id)
            pending_requests.task_done()

async def process_get_deals(interaction: discord.Interaction, primary: str, storeids: str):
    """
    Process a getdeals request for a single store.

    Args:
        interaction: Discord interaction
        primary: The store ID (4 digits) - now always a single store
        storeids: Deprecated, kept for compatibility but ignored
    """
    logging.info(f"🚀 process_get_deals: starting for store={primary}, user={interaction.user.id}")
    cleanup_targets: list[str] = []
    try:
        user_id = str(interaction.user.id)
        usage_recorded = False

        def _record_usage_once() -> None:
            nonlocal usage_recorded
            if usage_recorded:
                return
            _increment_getdeals_usage(user_id)
            usage_recorded = True

        # Single store mode - primary should be a 4-digit store ID
        store_id = primary.strip()
        if not store_id.isdigit() or len(store_id) != 4:
            logging.warning(f"❌ process_get_deals: invalid store ID '{store_id}'")
            await safe_followup_send(interaction, content="❌ Please provide a valid 4-digit store ID.", ephemeral=True)
            return

        # Look up the store's ZIP code
        logging.info(f"🔍 process_get_deals: looking up ZIP for store {store_id}")
        actual_zip = "00000"
        states_json = get_stores_by_state()
        for st_list in states_json.values():
            for st_obj in st_list:
                if st_obj.get("storeId") == store_id:
                    actual_zip = st_obj.get("zipCode", "00000")
                    break
            if actual_zip != "00000":
                break

        if actual_zip == "00000":
            logging.warning(f"❌ process_get_deals: no ZIP found for store {store_id}")
            await safe_followup_send(interaction, content=f"❌ Could not find ZIP code for store ID {store_id}.", ephemeral=True)
            return

        logging.info(f"✅ process_get_deals: found ZIP {actual_zip} for store {store_id}")

        # Single store in list for compatibility with rest of code
        final_store_ids = [store_id]

        # Resolve working directory and nav params path
        script_dir = BASE_DIR if BASE_DIR else os.path.dirname(os.path.abspath(__file__))
        # Prefer the pruned catalogue. It was built by scanning all 8,615 nav
        # params at 16 stores spread across the US census regions and keeping
        # only those that returned clearance somewhere: 764 of 8,615, with every
        # dropped param backed by 15-16 stores that asked and found nothing.
        # Validated by re-scanning 400 randomly sampled dropped params at a
        # surveyed store -- 0 produced clearance, against 121 of 400 kept ones.
        #
        # nav_params.txt stays as the full catalogue: it is what a future survey
        # re-derives the pruned list from, and a param empty in August is not
        # empty forever.
        navparams_path = os.getenv("NAVPARAMS_PATH", "").strip()
        if not navparams_path:
            pruned = os.path.join(script_dir, "nav_params.pruned.txt")
            navparams_path = pruned if os.path.exists(pruned) else os.path.join(script_dir, "nav_params.txt")
        if not os.path.exists(navparams_path):
            await safe_followup_send(
                interaction,
                content=f"❌ nav_params.txt not found at {navparams_path}. Please contact an admin.",
                ephemeral=True
            )
            return
        # Ensure nav params file is not empty
        try:
            with open(navparams_path, "r", encoding="utf-8") as f:
                has_any = any(line.strip() for line in f)
            if not has_any:
                await safe_followup_send(
                    interaction,
                    content=f"❌ nav_params.txt at {navparams_path} is empty. Please contact an admin.",
                    ephemeral=True
                )
                return
        except Exception as e:
            await safe_followup_send(
                interaction,
                content=f"❌ Could not read nav_params.txt at {navparams_path}: {e}",
                ephemeral=True
            )
            return

        # Build the unique output file names for this user.
        # stockcheck.py creates two files:
        #   - {user_id}.stockcheck.{store_id}.jsonl (all products found)
        #   - {user_id}.signals.{store_id}.jsonl (clearance items to pass to products.py)
        stockcheck_output = os.path.join(script_dir, f"{user_id}.stockcheck.{store_id}.jsonl")
        clearance_file = os.path.join(script_dir, f"{user_id}.signals.{store_id}.jsonl")
        cleanup_targets.extend([stockcheck_output, clearance_file])
        # Remove stale files from prior runs so we don't mis-read old data
        for p in (stockcheck_output, clearance_file):
            try:
                if os.path.exists(p):
                    os.remove(p)
            except Exception:
                pass

        embed = discord.Embed(
            title="🔍 Searching for Clearance Deals",
            description=f"Scanning store `{store_id}`\n\n⏳ Please wait...",
            color=discord.Color.blue(),
            timestamp=datetime.now(ZoneInfo("America/New_York"))
        )
        embed.set_thumbnail(url="https://imgur.com/JbTB7Ki.png")
        embed.set_footer(text="This process usually takes a few minutes.")
        msg = await safe_followup_send(interaction, embed=embed, wait=True)
        logging.info(f"📨 process_get_deals: sent initial embed for store {store_id}")

        # A finished result for this store may still be valid. Serving it skips
        # both the scan and the enrichment pass -- the enrichment is 8 browsers
        # and up to a 15 minute timeout, so caching only the scan would leave
        # most of the wait in place.
        _cached = _deals_cache.get(store_id)
        if _cached:
            try:
                cached_uuid = str(uuid.uuid4())
                cached_file = os.path.join(OUTPUT_DIR, f"{cached_uuid}.json")
                shutil.copyfile(_cached, cached_file)
            except OSError as exc:
                logging.warning("process_get_deals: cache hit unusable for store %s: %s", store_id, exc)
            else:
                age = _deals_cache.age_and_expiry(store_id)
                logging.info(
                    "process_get_deals: served store %s from cache (age %.1fh, %.1fh left)",
                    store_id, (age[0] / 3600.0) if age else -1, (age[1] / 3600.0) if age else -1,
                )
                base_url = os.getenv("BASE_URL") or "https://example.com/deals/"
                if not base_url.endswith("/"):
                    base_url += "/"
                final_link = f"{base_url}{cached_uuid}"
                embed.color = discord.Color.green()
                embed.title = "✅ Clearance Deals Found!"
                embed.description = (
                    f"**📍 Store Scanned:** `{store_id}`\n\n"
                    f"🔗 [View Clearance Deals Here]({final_link})\n🛒 Enjoy your savings!"
                )
                embed.set_thumbnail(url="https://imgur.com/JbTB7Ki.png")
                await edit_embed_safe(msg, embed)
                _record_usage_once()
                log_user_activity_event(
                    source="bot",
                    action="getdeals_completed_cached",
                    user_id=str(interaction.user.id),
                    username=str(interaction.user),
                    guild_id=str(interaction.guild_id or ""),
                    details={"store_id": str(store_id), "zip_code": str(actual_zip), "cached": True},
                    output_link=final_link,
                )
                return


        # Run stockcheck.py with the new --user-id and --store-id flags (single store mode).
        # API mode is the default; browser mode remains opt-in for debugging/emergency use.
        configured_scanner_python = os.getenv("SCANNER_PYTHON", "").strip()
        venv_scanner_python = os.path.join(script_dir, "venv", "bin", "python3")
        scanner_python = (
            configured_scanner_python
            or (venv_scanner_python if os.path.exists(venv_scanner_python) else sys.executable)
        )
        logging.info(f"🔧 process_get_deals: scanner_python={scanner_python}")

        force_getdeals_browser = (
            os.getenv("GETDEALS_FORCE_BROWSER", "0").strip().lower()
            in {"1", "true", "yes", "on"}
        )
        # Go straight to the browser when the API is known-refused: a doomed
        # attempt costs the user wall-clock and spends gateway goodwill on a
        # question already answered. See transport_health.
        _api_scan_ok = _transport_health.should_try_api("scan")
        if not _api_scan_ok:
            logging.info(
                "process_get_deals: API scan transport is %s; starting in browser mode",
                _transport_health.status("scan"),
            )
        _scan_browser_first = force_getdeals_browser or not _api_scan_ok

        stock_requested_browsers = 0
        if _scan_browser_first:
            stock_requested_browsers, stock_capacity_limits = _resolve_interactive_browser_request(
                GETDEALS_STOCKCHECK_DESIRED_BROWSERS
            )
            if stock_requested_browsers != GETDEALS_STOCKCHECK_DESIRED_BROWSERS:
                logging.warning(
                    "process_get_deals: reducing stockcheck browsers from %s to %s due to current capacity %s",
                    GETDEALS_STOCKCHECK_DESIRED_BROWSERS,
                    stock_requested_browsers,
                    stock_capacity_limits,
                )

        stock_cmd = [
            scanner_python, os.path.join(script_dir, "stockcheck.py"),
            "--store-id", final_store_ids[0],
            "--user-id", user_id,
            "--navparams", navparams_path,
            # Route selection. --proxy-only is right where the pool is healthy
            # and the host address is not; it is exactly wrong where the reverse
            # holds, and then it is expensive rather than merely useless: a
            # degraded pool still answers slowly enough to look like progress,
            # so nothing trips the blocked detector and the scan crawls to its
            # timeout instead of failing fast. Measured on one deployment,
            # ~0.4 products/sec through a stale pool against ~148/sec direct.
            "--no-proxy" if GETDEALS_STOCKCHECK_NO_PROXY else "--proxy-only",
            "--concurrency", str(GETDEALS_STOCKCHECK_CONCURRENCY),
            "--per-proxy-rps", str(GETDEALS_STOCKCHECK_PER_PROXY_RPS),
            "--route-concurrency", str(GETDEALS_STOCKCHECK_ROUTE_CONCURRENCY),
            "--direct-concurrency", str(GETDEALS_STOCKCHECK_DIRECT_CONCURRENCY),
            "--max-proxies", str(GETDEALS_STOCKCHECK_MAX_PROXIES),
            "--genericerror-206-disable-threshold", str(GETDEALS_STOCKCHECK_206_DISABLE_THRESHOLD),
            "--genericerror-206-cooldown", str(GETDEALS_STOCKCHECK_206_COOLDOWN),
        ]
        if GETDEALS_STOCKCHECK_SKIP_PROXY_VALIDATE:
            stock_cmd.append("--skip-proxy-validate")
        if GETDEALS_STOCKCHECK_NO_JITTER:
            stock_cmd.append("--no-jitter")
        if _scan_browser_first:
            stock_cmd.extend([
                "--browser",
                "--multi-browser", str(max(1, stock_requested_browsers)),
            ])
        logging.info(f"🔧 process_get_deals: running stockcheck command: {' '.join(stock_cmd)}")
        logging.info(f"🔧 process_get_deals: cwd={script_dir}")
        _maybe_reap_orphan_scan_processes()
        try:
            stock_result = await _scan_scheduler.submit(
                cmd=stock_cmd,
                timeout=GETDEALS_STOCKCHECK_TIMEOUT_SECS,
                priority="interactive",
                user_id=user_id,
                cwd=script_dir,
                requested_browsers=stock_requested_browsers,
                allow_partial_browsers=False,
                # stockcheck names these from --user-id, which the scheduler
                # strips from its cache key so two users scanning one store
                # share the work. Declaring them here is what lets a cache hit
                # or dedup follower actually receive the files; without it they
                # got returncode 0 and an empty directory.
                output_paths=[stockcheck_output, clearance_file],
            )
        except TimeoutError as exc:
            logging.warning(
                "process_get_deals: stockcheck timed out waiting for scanner capacity "
                "(desired=%s, requested=%s, limits=%s): %s",
                GETDEALS_STOCKCHECK_DESIRED_BROWSERS,
                stock_requested_browsers,
                _capacity_manager.get_limits(),
                exc,
            )
            embed.color = discord.Color.red()
            embed.title = "❌ Request Failed"
            embed.description = f"⚠️ {_getdeals_failure_message(timed_out=True)}"
            await edit_embed_safe(msg, embed)
            return
        stdout = stock_result.get("stdout", "")
        stderr = _strip_known_benign_stderr_noise(stock_result.get("stderr", ""))
        rc_raw = stock_result.get("returncode", -1)
        rc = int(rc_raw) if rc_raw is not None else -1

        # Automatic API -> browser fallback.
        #
        # Exit 3 means every first-page request was rejected, so the run proves
        # nothing about this store; without this the user is told "No Clearance
        # Items Found" and charged a weekly quota slot for a scan that never got
        # an answer.
        #
        # The browser path succeeds where the API path does not because it is a
        # real browser: it runs Akamai's JS sensor and produces a validated
        # _abck cookie, rather than only presenting a matching TLS fingerprint.
        # Verified from an address where every API request returned 206 --
        # browser mode still returned 758 products and 4 clearance signals.
        if not _scan_browser_first:
            _transport_health.record("scan", blocked=(rc == STOCKCHECK_EXIT_ALL_BLOCKED))

        if rc == STOCKCHECK_EXIT_ALL_BLOCKED and not _scan_browser_first:
            logging.warning(
                "process_get_deals: API path was blocked for store %s; retrying in browser mode",
                store_id,
            )
            embed.color = discord.Color.orange()
            embed.title = "🔄 Retrying"
            embed.description = "🌐 Switching to browser mode for this scan..."
            await edit_embed_safe(msg, embed)

            browser_slots, _limits = _resolve_interactive_browser_request(
                GETDEALS_STOCKCHECK_DESIRED_BROWSERS
            )
            browser_cmd = list(stock_cmd) + [
                "--browser", "--multi-browser", str(max(1, browser_slots)),
            ]
            try:
                stock_result = await _scan_scheduler.submit(
                    cmd=browser_cmd,
                    timeout=GETDEALS_STOCKCHECK_TIMEOUT_SECS,
                    priority="interactive",
                    user_id=user_id,
                    cwd=script_dir,
                    requested_browsers=max(1, browser_slots),
                    allow_partial_browsers=True,
                    output_paths=[stockcheck_output, clearance_file],
                )
            except TimeoutError as exc:
                logging.warning(
                    "process_get_deals: browser fallback could not acquire capacity: %s", exc
                )
            else:
                stdout = stock_result.get("stdout", "")
                stderr = _strip_known_benign_stderr_noise(stock_result.get("stderr", ""))
                rc_raw = stock_result.get("returncode", -1)
                rc = int(rc_raw) if rc_raw is not None else -1
                logging.info(
                    "process_get_deals: browser fallback finished returncode=%s", rc
                )
        allocated = stock_result.get("allocated_browser_slots", 0)
        limits = stock_result.get("capacity_limits", {})
        logging.info(f"🔧 process_get_deals: stockcheck finished returncode={rc} allocated_slots={allocated} limits={limits}")
        logging.info(f"🔧 process_get_deals: stockcheck stdout={stdout if stdout else 'empty'}")
        logging.info(f"🔧 process_get_deals: stockcheck stderr={stderr if stderr else 'empty'}")
        if stock_result.get("timed_out"):
            logging.error(f"❌ process_get_deals: stockcheck timed out after {GETDEALS_STOCKCHECK_TIMEOUT_SECS}s")
            embed.color = discord.Color.red()
            embed.title = "❌ Request Failed"
            embed.description = f"⚠️ {_getdeals_failure_message(stderr, timed_out=True)}"
            await edit_embed_safe(msg, embed)
            return
        if rc == STOCKCHECK_EXIT_ALL_BLOCKED:
            # Even browser mode was refused. That is not "no clearance here" and
            # not a crash -- the scan never got an answer, so say so and leave
            # the user's weekly quota untouched (recorded further down).
            logging.error(
                "❌ process_get_deals: store %s was blocked on every request (rc=%s)",
                store_id, rc,
            )
            embed.color = discord.Color.red()
            embed.title = "❌ Scan Blocked"
            embed.description = (
                "🚫 Home Depot rejected every request for this scan, so it never got "
                "an answer for this store.\n\n"
                "This did **not** use one of your weekly scans — please try again in "
                "a few minutes."
            )
            await edit_embed_safe(msg, embed)
            return
        if rc != 0:
            logging.error(f"❌ process_get_deals: stockcheck failed with returncode={rc}")
            embed.color = discord.Color.red()
            embed.title = "❌ Request Failed"
            embed.description = f"⚠️ {_getdeals_failure_message(stderr)}"
            await edit_embed_safe(msg, embed)
            return
        logging.info(f"🔍 process_get_deals: checking for clearance file at {clearance_file}")
        file_exists = os.path.exists(clearance_file)
        file_size = os.path.getsize(clearance_file) if file_exists else 0
        logging.info(f"🔍 process_get_deals: file exists={file_exists}, size={file_size}")

        if not file_exists or file_size == 0:
            logging.warning(f"❌ process_get_deals: clearance file missing or empty: {clearance_file}")
            if _stderr_has_proxy_bootstrap_error(stderr):
                embed.color = discord.Color.red()
                embed.title = "❌ Request Failed"
                embed.description = f"⚠️ {_getdeals_failure_message(stderr)}"
                await edit_embed_safe(msg, embed)
                return
            embed.color = discord.Color.red()
            embed.title = "❌ No Clearance Items Found"
            embed.description = "🚫 No clearance items were found for the selected stores."
            _record_usage_once()
            await edit_embed_safe(msg, embed)
            return

        logging.info(f"✅ process_get_deals: clearance file found with {file_size} bytes, running products.py")
        embed.color = discord.Color.orange()
        embed.title = "🔄 Checking Clearance Pricing"
        embed.description = "💰 Analyzing discount percentages & verifying stock details..."
        await edit_embed_safe(msg, embed)
        _api_enrich_ok = _transport_health.should_try_api("enrich")
        if not _api_enrich_ok:
            logging.info(
                "process_get_deals: API enrichment transport is %s; starting in browser mode",
                _transport_health.status("enrich"),
            )
        _enrich_browser_first = force_getdeals_browser or not _api_enrich_ok

        products_requested_browsers = 0
        if _enrich_browser_first:
            products_requested_browsers, products_capacity_limits = _resolve_interactive_browser_request(
                GETDEALS_PRODUCTS_DESIRED_BROWSERS
            )
            if products_requested_browsers != GETDEALS_PRODUCTS_DESIRED_BROWSERS:
                logging.warning(
                    "process_get_deals: reducing products.py browsers from %s to %s due to current capacity %s",
                    GETDEALS_PRODUCTS_DESIRED_BROWSERS,
                    products_requested_browsers,
                    products_capacity_limits,
                )

        # products.py derives its output name from --user-id too; declare it so a
        # cache hit or dedup follower gets the file rather than an empty path.
        products_outputs = [
            os.path.join(script_dir, f"all_products_{user_id}_{st}.json")
            for st in final_store_ids
        ]
        products_cmd = [
            scanner_python, os.path.join(script_dir, "products.py"),
            "--store-ids", final_store_ids[0],  # Single store mode
            "--zip-code", actual_zip,
            "--user-id", user_id,
            "--input-file", clearance_file,
            "--max-workers", str(GETDEALS_PRODUCTS_MAX_WORKERS),
            "--max-connections", str(GETDEALS_PRODUCTS_MAX_CONNECTIONS),
            "--mpi-chunk", str(GETDEALS_PRODUCTS_MPI_CHUNK),
        ]
        if GETDEALS_STOCKCHECK_NO_PROXY:
            products_cmd.append("--no-proxy")
        if _enrich_browser_first:
            products_cmd.extend([
                "--browser",
                "--multi-browser", str(max(1, products_requested_browsers)),
            ])
        logging.info(f"🔧 process_get_deals: running products command: {' '.join(products_cmd)}")
        _maybe_reap_orphan_scan_processes()
        try:
            products_result = await _scan_scheduler.submit(
                cmd=products_cmd,
                timeout=GETDEALS_PRODUCTS_TIMEOUT_SECS,
                priority="interactive",
                user_id=user_id,
                cwd=script_dir,
                requested_browsers=products_requested_browsers,
                allow_partial_browsers=False,
                output_paths=products_outputs,
            )
        except TimeoutError as exc:
            logging.warning(
                "process_get_deals: products.py timed out waiting for scanner capacity "
                "(desired=%s, requested=%s, limits=%s): %s",
                GETDEALS_PRODUCTS_DESIRED_BROWSERS,
                products_requested_browsers,
                _capacity_manager.get_limits(),
                exc,
            )
            await edit_embed_safe(msg, discord.Embed(
                title="❌ Request Failed",
                description=f"⚠️ {_getdeals_failure_message(timed_out=True)}",
                color=discord.Color.red()
            ))
            return
        p_stdout = products_result.get("stdout", "")
        p_stderr = _strip_known_benign_stderr_noise(products_result.get("stderr", ""))
        p_rc_raw = products_result.get("returncode", -1)
        p_rc = int(p_rc_raw) if p_rc_raw is not None else -1
        p_allocated = products_result.get("allocated_browser_slots", 0)
        p_limits = products_result.get("capacity_limits", {})
        if products_result.get("timed_out"):
            logging.error(f"❌ process_get_deals: products.py timed out after {GETDEALS_PRODUCTS_TIMEOUT_SECS}s")
            await edit_embed_safe(msg, discord.Embed(
                title="❌ Request Failed",
                description=f"⚠️ {_getdeals_failure_message(p_stderr, timed_out=True)}",
                color=discord.Color.red()
            ))
            return
        logging.info(
            f"🔧 process_get_deals: products.py finished returncode={p_rc} "
            f"allocated_slots={p_allocated} limits={p_limits}"
        )
        logging.info(f"🔧 process_get_deals: products.py stdout={p_stdout[:1000] if p_stdout else 'empty'}")
        logging.info(f"🔧 process_get_deals: products.py stderr={p_stderr[:1000] if p_stderr else 'empty'}")
        # Automatic API -> browser fallback for enrichment, mirroring the one the
        # scan already has.
        #
        # The API transport is refused under sustained use regardless of address:
        # measured from a clean IP, 758 items at 20 workers drew 1,390 Access
        # Denied responses and resolved nothing, while the same items through a
        # real browser drew zero. The browser runs Akamai's JS sensor and carries
        # a validated _abck; the API client only presents a matching TLS
        # fingerprint. Without this the scan finds the clearance and then the
        # user is told there is none.
        if not _enrich_browser_first:
            _transport_health.record("enrich", blocked=(p_rc == STOCKCHECK_EXIT_ALL_BLOCKED))
        if p_rc == STOCKCHECK_EXIT_ALL_BLOCKED and not _enrich_browser_first:
            logging.warning(
                "process_get_deals: enrichment was blocked for store %s; retrying in browser mode",
                final_store_ids[0],
            )
            embed.color = discord.Color.orange()
            embed.title = "🔄 Retrying"
            embed.description = "🌐 Switching to browser mode for pricing details..."
            await edit_embed_safe(msg, embed)

            fb_browsers, _fb_limits = _resolve_interactive_browser_request(
                GETDEALS_PRODUCTS_DESIRED_BROWSERS
            )
            fb_cmd = list(products_cmd) + ["--browser", "--multi-browser", str(max(1, fb_browsers))]
            try:
                products_result = await _scan_scheduler.submit(
                    cmd=fb_cmd,
                    timeout=GETDEALS_PRODUCTS_TIMEOUT_SECS,
                    priority="interactive",
                    user_id=user_id,
                    cwd=script_dir,
                    requested_browsers=max(1, fb_browsers),
                    allow_partial_browsers=True,
                    output_paths=products_outputs,
                )
            except TimeoutError as exc:
                logging.warning(
                    "process_get_deals: enrichment browser fallback could not acquire capacity: %s",
                    exc,
                )
            else:
                p_stdout = products_result.get("stdout", "")
                p_stderr = _strip_known_benign_stderr_noise(products_result.get("stderr", ""))
                p_rc_raw = products_result.get("returncode", -1)
                p_rc = int(p_rc_raw) if p_rc_raw is not None else -1
                logging.info(
                    "process_get_deals: enrichment browser fallback finished returncode=%s", p_rc
                )

        if p_rc == STOCKCHECK_EXIT_ALL_BLOCKED:
            # The scan found clearance; enrichment was refused. Presenting this
            # would show an empty page for a store we know has stock, and
            # charging for it would bill the user for a request that got no
            # answer. Same contract as a blocked scan.
            logging.error(
                "❌ process_get_deals: enrichment blocked for store %s (rc=%s)",
                final_store_ids[0], p_rc,
            )
            embed.color = discord.Color.red()
            embed.title = "❌ Scan Blocked"
            embed.description = (
                "🚫 Home Depot rejected the pricing lookups for this scan, so the "
                "deal details could not be retrieved.\n\n"
                "This did **not** use one of your weekly scans — please try again in "
                "a few minutes."
            )
            await edit_embed_safe(msg, embed)
            return
        if p_rc != 0:
            logging.error(f"❌ process_get_deals: products.py failed with returncode={p_rc}")
            embed.color = discord.Color.red()
            embed.title = "❌ Request Failed"
            embed.description = f"⚠️ {_getdeals_failure_message(p_stderr)}"
            await edit_embed_safe(msg, embed)
            return
        uuid_list = []
        for st in final_store_ids:
            original_name = os.path.join(script_dir, f"all_products_{user_id}_{st}.json")
            cleanup_targets.append(original_name)
            logging.info(f"🔍 process_get_deals: looking for output file: {original_name}")
            if os.path.exists(original_name):
                new_uuid = str(uuid.uuid4())
                new_file = os.path.join(OUTPUT_DIR, f"{new_uuid}.json")
                try:
                    shutil.move(original_name, new_file)
                    uuid_list.append(new_uuid)
                    logging.info(f"✅ process_get_deals: moved {original_name} to {new_file}")
                    # Cache the finished answer, not the raw scan.
                    _deals_cache.put(st, new_file)
                except Exception as e:
                    logging.error(f"❌ process_get_deals: error moving file: {e}")
            else:
                logging.warning(f"❌ process_get_deals: expected file not found: {original_name}")
        # Feed the cross-store lead pool before the scan output is discarded.
        # Detection needs only itemId and percentageOff, both of which the scan
        # already carries, so this costs no requests.
        try:
            _observed = auto_deals.clearance_items_from_scan(stockcheck_output)
            if _observed:
                _lead_store.record_scan(final_store_ids[0], _observed)
        except Exception:
            logging.exception("process_get_deals: could not record scan for auto-deals")

        cleanup_runtime_artifacts([clearance_file, stockcheck_output])
        if not uuid_list:
            embed.color = discord.Color.red()
            embed.title = "❌ Error Retrieving Results"
            embed.description = "⚠️ Could not retrieve product results. Please try again later."
            await edit_embed_safe(msg, embed)
            return
        base_url = os.getenv("BASE_URL") or "https://example.com/deals/"
        if not base_url.endswith("/"):
            base_url += "/"
        final_link = f"{base_url}{','.join(uuid_list)}"
        embed.color = discord.Color.green()
        embed.title = "✅ Clearance Deals Found!"
        embed.description = f"**📍 Store Scanned:** `{final_store_ids[0]}`\n\n🔗 [View Clearance Deals Here]({final_link})\n🛒 Enjoy your savings!"
        embed.set_thumbnail(url="https://imgur.com/JbTB7Ki.png")
        await edit_embed_safe(msg, embed)
        _record_usage_once()
        if interaction.channel:
            try:
                await interaction.channel.send(f"🔔 <@{interaction.user.id}> Your clearance deals are ready!")
            except Exception:
                logging.warning("process_get_deals: failed to send ready ping for user=%s", interaction.user.id)
        log_user_activity_event(
            source="bot",
            action="getdeals_completed",
            user_id=str(interaction.user.id),
            username=str(interaction.user),
            guild_id=str(interaction.guild_id or ""),
            details={"store_id": str(final_store_ids[0]), "zip_code": str(actual_zip)},
            output_link=final_link,
        )
    except Exception as e:
        err_embed = discord.Embed(
            title="🛑 Unexpected Error",
            description=f"❌ {_getdeals_failure_message(str(e))}",
            color=discord.Color.red()
        )
        await safe_followup_send(interaction, embed=err_embed)
        logging.exception("Error in process_get_deals")
        log_user_activity_event(
            source="bot",
            action="getdeals_failed",
            user_id=str(interaction.user.id),
            username=str(interaction.user),
            guild_id=str(interaction.guild_id or ""),
            details={"store_id": str(primary or ""), "error": str(e)[:500]},
        )
    finally:
        cleanup_runtime_artifacts(cleanup_targets)


MAINTENANCE_BYPASS_USER_ID = os.getenv("MAINTENANCE_BYPASS_USER_ID", "").strip()
MAINTENANCE_MESSAGE = "The bot is under maintenance. Please come back later."

def _maintenance_mode_enabled() -> bool:
    return os.getenv("BOT_MAINTENANCE_MODE", "0").strip() == "1"


# discord.py never dispatches an "on_application_command" event, so the handler
# that used to live here could not run: maintenance mode was permanently off, no
# command was logged, and its last line called bot._process_application_commands,
# which does not exist on commands.Bot (2.6.4) and would have raised. Its
# "checkstock:" branch was a third copy of routing that _route_component_interactions
# already owns.
#
# Both features it meant to provide are re-hung below on hooks the library really
# calls: tree.interaction_check runs before every application command, and
# on_app_command_completion runs after one succeeds.
async def _maintenance_gate(interaction: discord.Interaction) -> bool:
    if not _maintenance_mode_enabled():
        return True
    if str(interaction.user.id) == MAINTENANCE_BYPASS_USER_ID:
        return True
    try:
        if interaction.response.is_done():
            await interaction.followup.send(MAINTENANCE_MESSAGE, ephemeral=True)
        else:
            await interaction.response.send_message(MAINTENANCE_MESSAGE, ephemeral=True)
    except Exception:
        logging.exception("Failed to send maintenance-mode response")
    return False


# CommandTree.interaction_check is a method the tree awaits before running any
# application command -- an override point, not a decorator. Assigning the plain
# function onto the instance is what binds it; decorating with it merely *calls*
# it and throws the result away.
bot.tree.interaction_check = _maintenance_gate


@bot.event
async def on_app_command_completion(interaction: discord.Interaction, command):
    cmd_name = getattr(command, "qualified_name", None) or getattr(command, "name", "?")
    try:
        path = await asyncio.to_thread(
            log_event,
            "normal",
            f"User {interaction.user} (ID: {interaction.user.id}) ran /{cmd_name}",
        )
        logging.info(f"User {interaction.user} ran {cmd_name} -> {path}")
    except Exception:
        # Logging must never take a command down with it.
        logging.exception("Failed to log command invocation")


@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction, error: Exception):
    path = log_event(
        "danger",
        f"Error in command {interaction.data.get('name')} by {interaction.user}: {error}"
    )
    logging.exception(f"Command error -> {path}")




logging.info("Discord bot module loaded.")
