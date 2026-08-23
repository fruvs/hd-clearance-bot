import asyncio
import functools
import glob
import logging
import os
import random
import signal
import sqlite3
import string
import subprocess
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from typing import Iterable, Optional
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

import discord
import requests
from flask import jsonify, session

from config import (
    ADMIN,
    BASEACCESSROLEID,
    BASE_DIR,
    NATIONALACCESSROLEID,
    STATEACCESSROLEID,
    TOKEN,
)

try:
    import psutil  # type: ignore
except Exception:
    psutil = None
    logger.warning("psutil is unavailable; using reduced process cleanup fallbacks")

# ─── Database initialization ───────────────────────────────────────────────
DB_PATH = os.path.join(BASE_DIR, "watchlist.db")
RUNTIME_TEMP_DIR = os.path.join(BASE_DIR, os.getenv("RUNTIME_TEMP_SUBDIR", ".runtime_tmp"))
os.makedirs(RUNTIME_TEMP_DIR, exist_ok=True)

def init_db_file():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    # 1) User’s default state/ZIP & closest-stores
    cur.execute("""
    CREATE TABLE IF NOT EXISTS user_settings (
        user_id       TEXT    PRIMARY KEY,
        state         TEXT,
        zip_code      TEXT,
        stores_json   TEXT,
        state_updated TEXT,
        zip_updated   TEXT
    )""")

    # 2) Lock-in table for state-tier users
    cur.execute("""
    CREATE TABLE IF NOT EXISTS state_access (
        user_id TEXT    PRIMARY KEY,
        state   TEXT
    )""")

    # 3) Watchlist (for /watch, /mywatchlist & price-drop scans)
    cur.execute("""
    CREATE TABLE IF NOT EXISTS watchlist (
        user_id                   TEXT,
        item_id                   TEXT,
        store_id                  TEXT,
        brand_name                TEXT,
        product_label             TEXT,
        item_url                  TEXT,
        image_url                 TEXT,
        upc                       TEXT,
        store_zip_code            TEXT,
        original_price            REAL,
        dollar_off                REAL,
        percentage_off            REAL,
        clearance_price           REAL,
        in_store_stock            INTEGER,
        aisle                     TEXT,
        bay                       TEXT,
        location_desc             TEXT,
        last_notified             TEXT,
        current_value             REAL,
        current_clearance_value   REAL
    )""")

    conn.commit()
    conn.close()

# Run initialization on import
init_db_file()

# ─── Date helpers ───────────────────────────────────────────────────────────
def get_current_est_date_str():
    return datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")

def get_current_week_start():
    now = datetime.now(ZoneInfo("America/New_York"))
    start = now - timedelta(days=now.weekday())
    return start.strftime("%Y-%m-%d")

# ─── Database connection helper ─────────────────────────────────────────────
def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

# ─── Flask login decorator ──────────────────────────────────────────────────
def login_required(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        if not session.get("user"):
            return jsonify({"error": "authentication_required"}), 401
        return f(*args, **kwargs)
    return decorated

# ─── Discord (bot) helpers ──────────────────────────────────────────────────
async def safe_followup_send(
    interaction: discord.Interaction,
    *,
    allow_channel_fallback: bool = False,
    **kwargs,
):
    """
    Send an interaction response safely.
    - Uses `interaction.response.send_message` when not yet responded.
    - Uses followups after defer/respond.
    - Never falls back to public channel sends unless explicitly requested.
    """
    try:
        if not interaction.response.is_done():
            response_kwargs = dict(kwargs)
            response_kwargs.pop("wait", None)
            return await interaction.response.send_message(**response_kwargs)
        return await interaction.followup.send(**kwargs)
    except discord.InteractionResponded:
        try:
            return await interaction.followup.send(**kwargs)
        except discord.errors.NotFound:
            if not allow_channel_fallback:
                return None
            kwargs.pop("ephemeral", None)
            channel = getattr(interaction, "channel", None)
            if channel is None:
                return None
            return await channel.send(**kwargs)
    except discord.errors.NotFound:
        if not allow_channel_fallback:
            return None
        kwargs.pop("ephemeral", None)
        channel = getattr(interaction, "channel", None)
        if channel is None:
            return None
        return await channel.send(**kwargs)

async def edit_embed_safe(msg: discord.Message, embed: discord.Embed):
    try:
        await msg.edit(embed=embed)
    except Exception:
        logger.debug("edit_embed_safe failed for msg %s", getattr(msg, "id", "?"), exc_info=True)

def validate_numeric_input(value: str, field_name: str):
    if not value.isdigit():
        raise ValueError(f"{field_name} must be a numeric value")
    return True

def generate_unique_id(store_id, user_id):
    suffix = ''.join(random.choices(string.ascii_lowercase + string.digits, k=5))
    return f"{uuid.uuid4()}-{suffix}"

def fetch_user_roles(user_id):
    headers = {"Authorization": f"Bot {TOKEN}"}
    roles = set()
    for g in session.get("guilds", []):
        r = requests.get(f"https://discord.com/api/v10/guilds/{g['id']}/members/{user_id}", headers=headers)
        if r.status_code == 200:
            roles.update(r.json().get("roles", []))
    return roles

def has_access(env_var_name):
    required = os.getenv(env_var_name, "0")
    if required == "0":
        return True
    return required in session.get("roles", set())

def get_user_tier(interaction: discord.Interaction) -> str:
    # admin override
    if str(interaction.user.id) in [x.strip() for x in ADMIN.split(",") if x.strip()]:
        return "admin"
    # unlimited if all roles are "0"
    if BASEACCESSROLEID == "0" and STATEACCESSROLEID == "0" and NATIONALACCESSROLEID == "0":
        return "unlimited"
    member = interaction.user if isinstance(interaction.user, discord.Member) else None
    if not member:
        return "none"
    role_ids = [str(r.id) for r in member.roles]
    if any(r in role_ids for r in NATIONALACCESSROLEID.split(",")):
        return "national"
    if any(r in role_ids for r in STATEACCESSROLEID.split(",")):
        return "state"
    if any(r in role_ids for r in BASEACCESSROLEID.split(",")):
        return "basic"
    return "none"

# ─── Runtime temp helpers ───────────────────────────────────────────────────
def get_runtime_temp_dir(namespace: str = "default") -> str:
    safe_namespace = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in namespace)
    out_dir = os.path.join(RUNTIME_TEMP_DIR, safe_namespace or "default")
    os.makedirs(out_dir, exist_ok=True)
    return out_dir


def make_runtime_file_path(prefix: str, suffix: str = "", namespace: str = "default") -> str:
    temp_dir = get_runtime_temp_dir(namespace)
    return os.path.join(temp_dir, f"{prefix}_{uuid.uuid4().hex}{suffix}")


def cleanup_runtime_artifacts(targets: Optional[Iterable[str]]) -> list[str]:
    removed: list[str] = []
    if not targets:
        return removed

    for target in targets:
        if not target:
            continue
        matched = glob.glob(target)
        if not matched and os.path.exists(target):
            matched = [target]
        for path in matched:
            try:
                if os.path.isdir(path):
                    continue
                os.remove(path)
                removed.append(path)
            except FileNotFoundError:
                continue
            except Exception:
                continue
    return removed


ORPHAN_SCAN_SCRIPT_MARKERS = (
    "stockcheck.py",
    "products.py",
    "itemsearchworking.py",
    "find_stores.py",
    "local_proxy_forwarder.py",
    "hd_scan.py",
)


def reap_orphan_scan_processes(
    *,
    max_age_secs: int = 1800,
    script_markers: Optional[Iterable[str]] = None,
) -> int:
    """
    Kill orphaned scanner-related Python processes (typically ppid 1) older than *max_age_secs*.
    """
    markers = tuple(script_markers or ORPHAN_SCAN_SCRIPT_MARKERS)
    if not markers:
        return 0

    if not psutil:
        # Fallback for environments without psutil.
        killed = 0
        try:
            proc = subprocess.run(
                ["ps", "-axo", "pid=,ppid=,etimes=,command="],
                capture_output=True,
                text=True,
                check=False,
            )
        except Exception:
            return 0
        if proc.returncode != 0:
            return 0
        self_pid = os.getpid()
        age_limit = max(1, int(max_age_secs))
        for raw_line in proc.stdout.splitlines():
            line = (raw_line or "").strip()
            if not line:
                continue
            parts = line.split(None, 3)
            if len(parts) < 4:
                continue
            try:
                pid = int(parts[0])
                ppid = int(parts[1])
                age_secs = int(parts[2])
            except Exception:
                continue
            cmdline = parts[3]
            if pid <= 0 or pid == self_pid:
                continue
            if ppid not in (0, 1):
                continue
            if age_secs < age_limit:
                continue
            if not any(marker in cmdline for marker in markers):
                continue
            try:
                os.kill(pid, signal.SIGTERM)
                killed += 1
            except Exception:
                continue
        return killed

    now = time.time()
    killed = 0
    self_pid = os.getpid()
    for proc in psutil.process_iter(["pid", "ppid", "create_time", "cmdline", "name"]):
        try:
            pid = int(proc.info.get("pid") or 0)
            if pid <= 0 or pid == self_pid:
                continue
            ppid = int(proc.info.get("ppid") or 0)
            if ppid not in (0, 1):
                continue
            cmdline_list = proc.info.get("cmdline") or []
            cmdline = " ".join(str(x) for x in cmdline_list)
            if not cmdline:
                continue
            if not any(marker in cmdline for marker in markers):
                continue
            ctime = float(proc.info.get("create_time") or now)
            if (now - ctime) < max(1, int(max_age_secs)):
                continue
            try:
                proc.terminate()
            except Exception:
                pass
            try:
                proc.wait(timeout=1.5)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    continue
            killed += 1
        except Exception:
            continue
    return killed


# ─── Managed subprocess runner ───────────────────────────────────────────────
def _process_tree_rss_bytes(pid: Optional[int]) -> int:
    if not pid or not psutil:
        return 0

    def _private_or_rss_bytes(proc: "psutil.Process") -> int:
        try:
            full = proc.memory_full_info()
            uss = int(getattr(full, "uss", 0) or 0)
            if uss > 0:
                return uss
        except Exception:
            pass
        try:
            return int(proc.memory_info().rss)
        except Exception:
            return 0

    try:
        proc = psutil.Process(pid)
        rss = _private_or_rss_bytes(proc)
        for child in proc.children(recursive=True):
            try:
                rss += _private_or_rss_bytes(child)
            except Exception:
                continue
        return rss
    except Exception:
        return 0


def _snapshot_process_children(pid: Optional[int]) -> dict[int, float]:
    """
    Return descendant PIDs for *pid* with their create times.
    Helps safely terminate detached leftovers without PID-reuse races.
    """
    if not pid or not psutil:
        return {}
    out: dict[int, float] = {}
    try:
        parent = psutil.Process(pid)
        for child in parent.children(recursive=True):
            try:
                out[int(child.pid)] = float(child.create_time())
            except Exception:
                continue
    except Exception:
        return {}
    return out


def _terminate_tracked_children(children: dict[int, float], grace_seconds: float = 1.5) -> int:
    """
    Best-effort kill for tracked child processes that survived parent completion.
    Returns number of processes terminated.
    """
    if not psutil or not children:
        return 0
    terminated = 0
    for pid, expected_ctime in children.items():
        try:
            proc = psutil.Process(int(pid))
            # Skip unrelated processes when PID was reused.
            if abs(float(proc.create_time()) - float(expected_ctime)) > 0.5:
                continue
            try:
                proc.terminate()
            except Exception:
                pass
            deadline = time.monotonic() + max(0.25, grace_seconds)
            while time.monotonic() < deadline:
                if not proc.is_running():
                    break
                time.sleep(0.05)
            if proc.is_running():
                proc.kill()
            terminated += 1
        except Exception:
            continue
    return terminated


def _terminate_process_group(proc: subprocess.Popen, grace_seconds: float = 3.0) -> None:
    if proc.poll() is not None:
        return
    try:
        if os.name == "posix":
            os.killpg(proc.pid, signal.SIGTERM)
        else:
            proc.terminate()
    except Exception:
        try:
            proc.terminate()
        except Exception:
            pass

    deadline = time.monotonic() + max(0.5, grace_seconds)
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.1)

    try:
        if os.name == "posix":
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            proc.kill()
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


def _reap_posix_process_group(pgid: Optional[int], grace_seconds: float = 1.5) -> None:
    """
    Best-effort cleanup for orphaned children in a subprocess process-group.
    """
    if os.name != "posix" or not pgid:
        return
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        return
    except Exception:
        return

    deadline = time.monotonic() + max(0.25, grace_seconds)
    while time.monotonic() < deadline:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return
        except Exception:
            return
        time.sleep(0.05)

    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        return
    except Exception:
        return


# Cap on how much of each stream we retain in memory. The scanners are chatty
# and their stdout is only ever logged, so keeping the whole thing is pure cost;
# the head and tail are what any diagnosis actually uses.
SUBPROC_STREAM_CAP_BYTES = max(16 * 1024, int(os.getenv("SUBPROC_STREAM_CAP_BYTES", str(256 * 1024))))

# How often the psutil process-tree walks run inside the supervision loop. The
# loop itself has to tick fast to honour the timeout promptly, but two full
# recursive tree walks per tick, per concurrent scan, is a real CPU cost under
# load for numbers nobody reads at 200ms resolution.
_SUBPROC_POLL_INTERVAL_SECS = 0.2
_SUBPROC_SAMPLE_INTERVAL_SECS = max(
    _SUBPROC_POLL_INTERVAL_SECS, float(os.getenv("SUBPROC_SAMPLE_INTERVAL_SECS", "1.0"))
)


class _StreamDrainer(threading.Thread):
    """
    Continuously drain one of a child's pipes into a bounded buffer.

    A child that writes more than one pipe buffer (64 KiB on Linux and macOS)
    blocks in ``write()`` until someone reads. The supervision loop below polls
    ``proc.poll()`` and does not read, so without this the child wedges, the
    loop spins until the timeout expires, and a perfectly healthy scan is
    SIGTERMed and reported as a timeout -- after burning its entire timeout
    budget, which for stockcheck is an hour.

    Retention is capped at ``SUBPROC_STREAM_CAP_BYTES``: we keep the head and
    the tail and drop the middle, because a truncated-in-the-middle log is far
    more useful than an OOM from a scanner that logged a million lines.
    """

    def __init__(self, stream, cap: int = SUBPROC_STREAM_CAP_BYTES) -> None:
        super().__init__(daemon=True)
        self._stream = stream
        self._cap = max(1024, int(cap))
        self._head: list[str] = []
        self._head_len = 0
        self._tail: deque[str] = deque()
        self._tail_len = 0
        self._dropped = 0
        self._lock = threading.Lock()

    def run(self) -> None:
        try:
            while True:
                chunk = self._stream.read(8192)
                if not chunk:
                    break
                self._absorb(chunk)
        except Exception:
            # A closed/killed pipe is the normal way this thread ends.
            pass

    def _absorb(self, chunk: str) -> None:
        half = self._cap // 2
        with self._lock:
            if self._head_len < half:
                take = min(len(chunk), half - self._head_len)
                self._head.append(chunk[:take])
                self._head_len += take
                chunk = chunk[take:]
                if not chunk:
                    return
            self._tail.append(chunk)
            self._tail_len += len(chunk)
            while self._tail_len > half and len(self._tail) > 1:
                oldest = self._tail.popleft()
                self._tail_len -= len(oldest)
                self._dropped += len(oldest)

    def text(self) -> str:
        with self._lock:
            head = "".join(self._head)
            tail = "".join(self._tail)
            dropped = self._dropped
        if dropped:
            return f"{head}\n...[{dropped} bytes truncated]...\n{tail}"
        return head + tail


def run_managed_subprocess(
    cmd: list[str],
    timeout: Optional[int] = None,
    cwd: Optional[str] = None,
    cleanup_paths: Optional[Iterable[str]] = None,
    env: Optional[dict[str, str]] = None,
) -> dict:
    start = time.monotonic()
    proc = None
    pgid: Optional[int] = None
    tracked_children: dict[int, float] = {}
    stdout_text = ""
    stderr_text = ""
    timed_out = False
    max_rss_bytes = 0
    return_code: Optional[int] = None
    exit_reason = "not_started"

    popen_kwargs = {
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "cwd": cwd,
        "text": True,
        "env": env,
    }
    if os.name == "posix":
        popen_kwargs["preexec_fn"] = os.setsid

    try:
        proc = subprocess.Popen(cmd, **popen_kwargs)
        pid = proc.pid
        pgid = proc.pid if os.name == "posix" else None

        # Start draining immediately -- before the first poll -- so the child can
        # never block on a full pipe. See _StreamDrainer.
        out_drainer = _StreamDrainer(proc.stdout)
        err_drainer = _StreamDrainer(proc.stderr)
        out_drainer.start()
        err_drainer.start()

        for cpid, ctime in _snapshot_process_children(pid).items():
            tracked_children.setdefault(cpid, ctime)
        deadline = None if timeout is None else (start + float(timeout))

        next_sample_at = 0.0
        while proc.poll() is None:
            now = time.monotonic()
            if now >= next_sample_at:
                next_sample_at = now + _SUBPROC_SAMPLE_INTERVAL_SECS
                max_rss_bytes = max(max_rss_bytes, _process_tree_rss_bytes(pid))
                for cpid, ctime in _snapshot_process_children(pid).items():
                    tracked_children.setdefault(cpid, ctime)
            if deadline is not None and now >= deadline:
                timed_out = True
                exit_reason = "timed_out"
                _terminate_process_group(proc)
                break
            time.sleep(_SUBPROC_POLL_INTERVAL_SECS)

        # One final sample so a fast-exiting process still reports its footprint.
        max_rss_bytes = max(max_rss_bytes, _process_tree_rss_bytes(pid))

        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            for cpid, ctime in _snapshot_process_children(pid).items():
                tracked_children.setdefault(cpid, ctime)
            _terminate_process_group(proc)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass

        # The drainers end when their pipes hit EOF, which happens once every
        # writer -- the child and any grandchild that inherited the fd -- is
        # gone. Bound the join so a detached grandchild holding the pipe open
        # cannot wedge the supervisor.
        out_drainer.join(timeout=5)
        err_drainer.join(timeout=5)
        stdout_text = out_drainer.text()
        stderr_text = err_drainer.text()

        return_code = proc.returncode
        if not timed_out:
            exit_reason = "completed" if return_code == 0 else f"exit_{return_code}"

    except Exception as exc:
        stderr_text = f"{type(exc).__name__}: {exc}"
        exit_reason = "spawn_failed"
        return_code = -1
    finally:
        if proc is not None:
            try:
                if proc.poll() is None:
                    _terminate_process_group(proc, grace_seconds=1.5)
            except Exception:
                pass
            try:
                proc.wait(timeout=1)
            except Exception:
                pass
            for stream_name in ("stdout", "stderr", "stdin"):
                try:
                    stream = getattr(proc, stream_name, None)
                    if stream:
                        stream.close()
                except Exception:
                    pass
            try:
                _reap_posix_process_group(pgid if os.name == "posix" else None)
            except Exception:
                pass
            try:
                for cpid, ctime in _snapshot_process_children(proc.pid).items():
                    tracked_children.setdefault(cpid, ctime)
            except Exception:
                pass
            try:
                killed_children = _terminate_tracked_children(tracked_children)
                if killed_children:
                    logger.warning(
                        "run_managed_subprocess cleaned up %d lingering child process(es) for pid=%s",
                        killed_children,
                        getattr(proc, "pid", None),
                    )
            except Exception:
                pass
        cleanup_runtime_artifacts(cleanup_paths)

    duration = max(0.0, time.monotonic() - start)
    return {
        "cmd": list(cmd),
        "pid": getattr(proc, "pid", None),
        "returncode": return_code,
        "stdout": stdout_text,
        "stderr": stderr_text,
        "duration_secs": duration,
        "timed_out": timed_out,
        "exit_reason": exit_reason,
        "max_rss_bytes": max_rss_bytes,
        "cwd": cwd or os.getcwd(),
    }


# Dedicated pool for subprocess supervision.
#
# This used to be asyncio.to_thread(), which runs on the loop's *default*
# executor -- a pool capped at min(32, cpu_count + 4) and shared with everything
# else in the process that calls run_in_executor(None, ...): discord.py's
# internals and bot.py's watchlist batch path among them.
#
# Each supervision call occupies its thread for the whole lifetime of the scan,
# and stockcheck's timeout budget is an hour. So a burst of /getdeals could pin
# every default-executor thread for a very long time and starve unrelated work,
# and the scheduler's own worker_count (2x CPU, up to 48) could never be
# realised because the default executor is smaller than it -- 20 workers behind
# 14 threads on a 10-core box.
#
# An isolated, generously sized pool decouples the two: scan supervision can no
# longer starve the event loop's thread pool, and the scheduler's configured
# concurrency is the concurrency you actually get. These threads are almost
# always blocked in sleep/wait, not burning CPU, so a high cap is cheap.
_SUBPROC_EXECUTOR_MAX_WORKERS = max(
    8,
    int(
        os.getenv(
            "SUBPROC_EXECUTOR_WORKERS",
            os.getenv("SCAN_SCHEDULER_WORKERS", str(max(16, min(64, (os.cpu_count() or 8) * 4)))),
        )
    ),
)
_subproc_executor = ThreadPoolExecutor(
    max_workers=_SUBPROC_EXECUTOR_MAX_WORKERS,
    thread_name_prefix="subproc-supervisor",
)


async def run_managed_subprocess_async(
    cmd: list[str],
    timeout: Optional[int] = None,
    cwd: Optional[str] = None,
    cleanup_paths: Optional[Iterable[str]] = None,
    env: Optional[dict[str, str]] = None,
) -> dict:
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        _subproc_executor,
        functools.partial(
            run_managed_subprocess,
            cmd,
            timeout,
            cwd,
            cleanup_paths,
            env,
        ),
    )


# ─── Async subprocess helper (backward-compatible) ───────────────────────────
async def run_script_async(
    cmd: list[str],
    timeout: Optional[int] = None,
    cwd: Optional[str] = None,
    cleanup_paths: Optional[Iterable[str]] = None,
):
    result = await run_managed_subprocess_async(
        cmd=cmd,
        timeout=timeout,
        cwd=cwd,
        cleanup_paths=cleanup_paths,
    )
    return result.get("stdout", "").strip(), result.get("stderr", "").strip()
