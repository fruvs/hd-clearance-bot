#!/usr/bin/env python3
"""
Main launcher for the Clearance Scout bot and Flask web server.

Architecture:
- Flask web server runs in a daemon thread (serves the website + API)
- Discord bot runs in the main thread (handles slash commands + watchlist monitoring)
- Graceful shutdown handling for clean termination

The Flask server is set as a daemon thread so it shuts down when the bot exits.
The bot can be stopped via SIGINT (Ctrl+C) or SIGTERM.
"""

import threading
import time
import logging
import signal
import sys
import os
import socket
import importlib
import fcntl
import faulthandler
import builtins
import ssl
import subprocess
from pathlib import Path
from urllib import error as urllib_error, request as urllib_request
from dotenv import load_dotenv

# Configure logging before importing other modules.
# Size-bounded: an unrotated bot.log previously reached 879 MB in deployment.
from logging_setup import configure_logging, prune_log_archive

configure_logging()
prune_log_archive(Path(__file__).resolve().parent / "logs")

logger = logging.getLogger(__name__)
PID_FILE = Path(__file__).with_name("main.pid")
LOCK_FILE = Path(__file__).with_name("main.lock")
CRASH_LOG_FILE = Path(__file__).with_name("main_crash.log")
STALE_LOCK_GLOB = f"{LOCK_FILE.name}.stale.*"

# Keep supervisor config in sync with bot/flask modules that already read `.env`.
load_dotenv()

# Maintenance-mode toggle for Discord commands.
# Set BOT_MAINTENANCE_MODE=1 to block all commands except the bypass user.
BOT_MAINTENANCE_MODE = os.getenv("BOT_MAINTENANCE_MODE", "0").strip()
os.environ["BOT_MAINTENANCE_MODE"] = BOT_MAINTENANCE_MODE

bot = None
TOKEN = None
_bot_module = None
_start_servers = None
_restart_requested = threading.Event()
_restart_reason = ""
_DISCORD_PREFLIGHT_CACHE_TTL_SECONDS = float(
    os.getenv("DISCORD_PREFLIGHT_CACHE_TTL_SECONDS", "1800")
)
_DISCORD_PREFLIGHT_FORCE_RUN_AFTER_FAILURES = max(
    1, int(os.getenv("DISCORD_PREFLIGHT_FORCE_RUN_AFTER_FAILURES", "3"))
)
_DISCORD_PREFLIGHT_FORCE_LOGIN_AFTER_DNS_FAILURES = max(
    1, int(os.getenv("DISCORD_PREFLIGHT_FORCE_LOGIN_AFTER_DNS_FAILURES", "3"))
)
_STARTUP_CONTROL_FILE_GRACE_SECONDS = max(
    0.0, float(os.getenv("STARTUP_CONTROL_FILE_GRACE_SECONDS", "8"))
)
_discord_preflight_last_success: tuple[float, tuple[int, int, int, tuple]] | None = None


def _configure_open_file_limit() -> None:
    """Raise the soft fd limit before browser automation opens many pipes."""
    try:
        import resource
    except Exception as exc:
        logger.warning("Could not import resource module to configure open-file limit: %s", exc)
        return

    target = max(256, int(os.getenv("MAIN_NOFILE_SOFT_LIMIT", "4096")))
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft >= target:
            logger.info("Open-file soft limit is %s; target=%s", soft, target)
            return
        new_soft = target if hard == resource.RLIM_INFINITY else min(target, hard)
        if new_soft <= soft:
            logger.warning(
                "Open-file soft limit remains %s; hard limit %s is below target %s",
                soft,
                hard,
                target,
            )
            return
        resource.setrlimit(resource.RLIMIT_NOFILE, (new_soft, hard))
        logger.info("Raised open-file soft limit from %s to %s (hard=%s)", soft, new_soft, hard)
    except Exception:
        logger.exception("Failed to configure open-file limit")


_configure_open_file_limit()


def _load_bot_runtime(*, force_reload: bool = False) -> tuple[object, str]:
    """
    Return a fresh bot module instance when retries need a clean HTTP session.

    `discord.py` closes its aiohttp session during failed startup attempts, so
    reusing the same imported singleton can crash on the next `bot.run()` with
    "Session is closed". Reload the module for retry paths to rebuild the bot,
    task loops, and HTTP client from scratch.
    """
    global _bot_module, bot, TOKEN
    try:
        if _bot_module is None:
            import bot as imported_bot_module
            _bot_module = imported_bot_module
        elif force_reload:
            _bot_module = importlib.reload(_bot_module)
        bot = _bot_module.bot
        TOKEN = _bot_module.TOKEN
        logger.info("Using bot.py%s", " (reloaded)" if force_reload else "")
        return bot, TOKEN
    except Exception:
        logger.exception("Could not import bot module! Check bot.py and runtime dependencies.")
        raise


def _load_flask_runtime() -> object:
    global _start_servers
    try:
        if _start_servers is None:
            from flask_app import start_servers as imported_start_servers

            _start_servers = imported_start_servers
        return _start_servers
    except Exception:
        logger.exception("Could not import flask_app.start_servers! Check Flask runtime dependencies.")
        raise

# Global flag for shutdown coordination
_shutdown_event = threading.Event()
_flask_thread = None
_lock_handle = None
_flask_watchdog_thread = None
_watchlist_watchdog_thread = None
_listening_pid_lookup_available: bool | None = None
_crash_log_handle = None
_flask_terminal_startup_error: str | None = None
_flask_terminal_startup_error_lock = threading.Lock()
_loopback_probe_unknown_ports: set[int] = set()
_IN_PROCESS_SUPERVISOR_GUARD_ATTR = "_clearancescout_supervisor_pid"
_port_listener_lookup_available: bool | None = None
_last_flask_health_success_monotonic = time.monotonic()


def _configure_fault_logging() -> None:
    """
    Capture fatal interpreter crashes that bypass normal exception handling.

    The live failure on 2026-04-07 stopped the supervisor mid-watchlist cycle
    without a Python traceback, which strongly suggests an abrupt native/runtime
    abort. `faulthandler` gives the next occurrence a stack dump.
    """
    global _crash_log_handle
    if _crash_log_handle is not None:
        return
    try:
        crash_log_handle = CRASH_LOG_FILE.open("a", encoding="utf-8")
        crash_log_handle.write(f"\n\n===== crash logging enabled pid={os.getpid()} =====\n")
        crash_log_handle.flush()
        faulthandler.enable(file=crash_log_handle, all_threads=True)
        _crash_log_handle = crash_log_handle
        logger.info("Native crash logging enabled at %s", CRASH_LOG_FILE)
    except Exception:
        logger.exception("Failed to enable native crash logging at %s", CRASH_LOG_FILE)


def _set_flask_terminal_startup_error(reason: str | None) -> None:
    global _flask_terminal_startup_error
    with _flask_terminal_startup_error_lock:
        _flask_terminal_startup_error = reason


def _get_flask_terminal_startup_error() -> str | None:
    with _flask_terminal_startup_error_lock:
        return _flask_terminal_startup_error


def _describe_flask_bind_failure(exc: BaseException) -> str | None:
    """
    Return a concise bind/startup failure reason when Werkzeug masks it with SystemExit.
    """
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, PermissionError):
            return f"permission denied while binding Flask port: {current}"
        if isinstance(current, OSError) and getattr(current, "errno", None) in {48, 98}:
            return f"Flask port already in use: {current}"
        message = f"{type(current).__name__}: {current}".lower()
        if "address already in use" in message:
            return f"Flask port already in use: {current}"
        if "operation not permitted" in message and "bind" in message:
            return f"permission denied while binding Flask port: {current}"
        current = current.__cause__ or current.__context__
    return None


def _log_unhandled_thread_exception(args) -> None:
    logger.error(
        "Unhandled exception in thread %s",
        getattr(args.thread, "name", "unknown"),
        exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
    )


threading.excepthook = _log_unhandled_thread_exception


def _acquire_in_process_supervisor_guard() -> bool:
    """
    Prevent duplicate supervisor loops inside the same Python interpreter.

    On macOS the advisory file lock is per-process, so if another part of the
    app imports `main` and calls `main()` again, that second supervisor can slip
    past `flock()` and create the alternating `main`/`__main__` retry loops
    seen in `bot.log`. A `builtins` marker blocks that in-process re-entry.
    """
    current_pid = os.getpid()
    owner_pid = getattr(builtins, _IN_PROCESS_SUPERVISOR_GUARD_ATTR, None)
    if owner_pid == current_pid:
        logger.warning(
            "Supervisor already initialized inside PID %s; skipping in-process duplicate launch.",
            current_pid,
        )
        return False
    setattr(builtins, _IN_PROCESS_SUPERVISOR_GUARD_ATTR, current_pid)
    return True


def _release_in_process_supervisor_guard() -> None:
    current_pid = os.getpid()
    owner_pid = getattr(builtins, _IN_PROCESS_SUPERVISOR_GUARD_ATTR, None)
    if owner_pid == current_pid:
        try:
            delattr(builtins, _IN_PROCESS_SUPERVISOR_GUARD_ATTR)
        except AttributeError:
            pass


def _find_listening_pid(port: int) -> tuple[int | None, str | None]:
    """
    Return the PID/cmdline currently listening on `port`, if discoverable.

    This is a guard against legacy/stale supervisors that predate the lock file
    and are still serving traffic. In that case a replacement instance should
    exit instead of sitting around retrying forever.
    """
    global _listening_pid_lookup_available

    if _listening_pid_lookup_available is False:
        return None, None

    try:
        import psutil
    except Exception:
        _listening_pid_lookup_available = False
        return None, None

    try:
        connections = psutil.net_connections(kind="inet")
    except (psutil.AccessDenied, PermissionError):
        if _listening_pid_lookup_available is not False:
            logger.warning(
                "Disabling listening-process lookup for port %s: psutil access denied in this environment",
                port,
            )
        _listening_pid_lookup_available = False
        return None, None
    except OSError as exc:
        if exc.errno == 1:
            if _listening_pid_lookup_available is not False:
                logger.warning(
                    "Disabling listening-process lookup for port %s: OS denied process inspection",
                    port,
                )
            _listening_pid_lookup_available = False
            return None, None
        logger.exception("Failed to inspect listening process on port %s", port)
        return None, None
    except Exception as exc:
        if exc.__class__.__name__ == "AccessDenied":
            if _listening_pid_lookup_available is not False:
                logger.warning(
                    "Disabling listening-process lookup for port %s: psutil access denied in this environment",
                    port,
                )
            _listening_pid_lookup_available = False
            return None, None
        logger.exception("Failed to inspect listening process on port %s", port)
        return None, None

    try:
        for conn in connections:
            if conn.status != psutil.CONN_LISTEN or not conn.laddr:
                continue
            if conn.laddr.port != port:
                continue
            pid = conn.pid
            if pid is None:
                return None, None
            try:
                proc = psutil.Process(pid)
                cmdline = " ".join(proc.cmdline()).strip() or proc.name()
            except Exception:
                cmdline = None
            return pid, cmdline
    except (psutil.AccessDenied, PermissionError):
        if _listening_pid_lookup_available is not False:
            logger.warning(
                "Disabling listening-process lookup for port %s: psutil access was denied while iterating connections",
                port,
            )
        _listening_pid_lookup_available = False
        return None, None
    except OSError as exc:
        if exc.errno == 1:
            if _listening_pid_lookup_available is not False:
                logger.warning(
                    "Disabling listening-process lookup for port %s: OS denied process inspection while iterating connections",
                    port,
                )
            _listening_pid_lookup_available = False
            return None, None
        logger.exception("Failed to inspect listening process on port %s", port)
    except Exception as exc:
        if exc.__class__.__name__ == "AccessDenied":
            if _listening_pid_lookup_available is not False:
                logger.warning(
                    "Disabling listening-process lookup for port %s: psutil access was denied while iterating connections",
                    port,
                )
            _listening_pid_lookup_available = False
            return None, None
        logger.exception("Failed to inspect listening process on port %s", port)
    return None, None


def _read_pid_path(path: Path) -> int | None:
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None
    except Exception:
        logger.exception("Failed to read PID from %s", path)
        return None
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        logger.warning("Ignoring invalid PID value in %s: %r", path, raw)
        return None


def _iter_supervisor_control_paths() -> list[Path]:
    paths: list[Path] = [PID_FILE, LOCK_FILE]
    try:
        paths.extend(sorted(LOCK_FILE.parent.glob(STALE_LOCK_GLOB)))
    except Exception:
        logger.exception("Failed to enumerate stale lock files via %s", STALE_LOCK_GLOB)
    return paths


def _pid_matches_supervisor_script(pid: int) -> bool:
    try:
        import psutil
    except Exception:
        return False

    try:
        cmdline = psutil.Process(pid).cmdline()
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return False
    except (psutil.AccessDenied, PermissionError, OSError):
        return False
    except Exception:
        logger.exception("Failed to inspect candidate supervisor PID %s", pid)
        return False
    return bool(cmdline and "main.py" in " ".join(cmdline))


def _find_other_supervisors_from_control_files() -> list[tuple[int, Path]]:
    """
    Find live `main.py` supervisors referenced by the current/stale control files.

    If `main.lock` was renamed or replaced on disk, advisory locking alone is no
    longer enough to prevent a second supervisor from starting because the old
    process still owns the old inode. Scanning the known lock artifacts closes
    that hole before startup continues.
    """
    matches: list[tuple[int, Path]] = []
    seen_pids: set[int] = set()
    for path in _iter_supervisor_control_paths():
        pid = _read_pid_path(path)
        if pid is None or pid == os.getpid() or pid in seen_pids:
            continue
        seen_pids.add(pid)
        if _pid_matches_supervisor_script(pid):
            matches.append((pid, path))
    return matches


def _wait_for_control_file_supervisors_to_clear(
    timeout_seconds: float,
    poll_interval_seconds: float = 0.25,
) -> list[tuple[int, Path]]:
    """
    Give shutdown-triggered restarts a brief grace period before failing startup.

    `restart.py` sends SIGTERM and immediately launches a replacement once the
    target PID looks gone. In practice the old supervisor can still be finishing
    cleanup with a stale `main.pid`, which causes the replacement to exit early
    even though the handoff would succeed moments later.
    """
    timeout_seconds = max(0.0, timeout_seconds)
    poll_interval_seconds = max(0.05, poll_interval_seconds)
    deadline = time.monotonic() + timeout_seconds
    matches = _find_other_supervisors_from_control_files()
    while matches and time.monotonic() < deadline:
        time.sleep(poll_interval_seconds)
        matches = _find_other_supervisors_from_control_files()
    return matches


def run_flask_forever():
    """
    Run the Flask server loop and always attempt recovery.

    Root cause addressed:
    Previously this loop stopped after a small number of quick failures,
    leaving the web origin down until a full bot restart.
    """
    restart_count = 0
    backoff = 1.0
    max_backoff = 30.0

    while not _shutdown_event.is_set():
        try:
            _set_flask_terminal_startup_error(None)
            backoff = 1.0
            logger.info("Starting Flask server...")
            start_servers = _load_flask_runtime()
            start_servers()  # blocks until server stops
            if _shutdown_event.is_set():
                break
            restart_count += 1
            logger.warning(
                "Flask server exited unexpectedly; restarting (attempt #%s) in %.1fs",
                restart_count,
                backoff,
            )
            if _shutdown_event.wait(timeout=backoff):
                break
            backoff = min(max_backoff, backoff * 1.8)
        except BaseException as exc:
            if isinstance(exc, KeyboardInterrupt):
                raise
            bind_failure = _describe_flask_bind_failure(exc)
            if bind_failure is not None:
                _set_flask_terminal_startup_error(bind_failure)
                logger.error("Flask startup aborted: %s", bind_failure)
                return
            restart_count += 1
            logger.exception(
                "Flask server crashed; restarting (attempt #%s) in %.1fs",
                restart_count,
                backoff,
            )
            if _shutdown_event.wait(timeout=backoff):
                break
            backoff = min(max_backoff, backoff * 1.8)


def _start_flask_thread() -> threading.Thread:
    flask_thread = threading.Thread(
        target=run_flask_forever,
        name="FlaskServer",
        daemon=True,
    )
    flask_thread.start()
    logger.info("Flask server thread started")
    return flask_thread


def _can_connect_local_port(port: int) -> bool | None:
    attempts = max(1, int(os.getenv("FLASK_LOOPBACK_PROBE_ATTEMPTS", "3")))
    timeout_seconds = max(1.0, float(os.getenv("FLASK_LOOPBACK_PROBE_TIMEOUT_SECS", "1.5")))
    retry_delay = max(0.05, float(os.getenv("FLASK_LOOPBACK_PROBE_RETRY_DELAY_SECS", "0.2")))
    saw_unknown = False

    for attempt in range(1, attempts + 1):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=timeout_seconds):
                return True
        except PermissionError:
            saw_unknown = True
            if port not in _loopback_probe_unknown_ports:
                logger.warning(
                    "Loopback probe for port %s is blocked by this environment; treating Flask health as unknown",
                    port,
                )
                _loopback_probe_unknown_ports.add(port)
            break
        except OSError as exc:
            if getattr(exc, "errno", None) == 1:
                saw_unknown = True
                if port not in _loopback_probe_unknown_ports:
                    logger.warning(
                        "Loopback probe for port %s is blocked by this environment; treating Flask health as unknown",
                        port,
                    )
                    _loopback_probe_unknown_ports.add(port)
                break
            if attempt >= attempts:
                logger.warning(
                    "Loopback probe for port %s failed after %s attempts: %s",
                    port,
                    attempts,
                    exc,
                )
                return False
            time.sleep(retry_delay)

    if saw_unknown:
        return None
    return False


def _wait_for_flask_ready(port: int, timeout_seconds: float = 10.0) -> bool | None:
    deadline = time.monotonic() + timeout_seconds
    saw_unknown = False
    while time.monotonic() < deadline:
        status = _can_connect_local_port(port)
        if status is True:
            return True
        if status is None:
            saw_unknown = True
        if _shutdown_event.wait(timeout=0.5):
            return False
    status = _can_connect_local_port(port)
    if status is None:
        return None if saw_unknown else False
    return status


def _probe_flask_health_endpoints(
    port: int,
    *,
    paths: tuple[str, ...],
    attempts: int,
    timeout_seconds: float,
    retry_delay: float,
    user_agent: str,
) -> bool | None:
    ssl_context = ssl._create_unverified_context()
    saw_unknown = False

    for attempt in range(1, attempts + 1):
        for path in paths:
            urls = (
                f"https://127.0.0.1:{port}{path}",
                f"http://127.0.0.1:{port}{path}",
            )
            for url in urls:
                req = urllib_request.Request(
                    url,
                    headers={"Connection": "close", "User-Agent": user_agent},
                )
                try:
                    with urllib_request.urlopen(req, timeout=timeout_seconds, context=ssl_context) as response:
                        return 200 <= getattr(response, "status", 0) < 500
                except urllib_error.HTTPError as exc:
                    return 200 <= exc.code < 500
                except ssl.SSLError:
                    continue
                except PermissionError:
                    saw_unknown = True
                    break
                except OSError as exc:
                    if getattr(exc, "errno", None) == 1:
                        saw_unknown = True
                        break
                    continue
                except Exception:
                    continue
            if saw_unknown:
                break
        if saw_unknown:
            break
        if attempt < attempts:
            time.sleep(retry_delay)

    if saw_unknown:
        return None
    return False


def _probe_flask_health_endpoint(port: int) -> bool | None:
    """
    Confirm the app can answer a real loopback health request.

    Raw TCP connects can time out temporarily while the embedded server is
    saturated even though the listener is still alive. Before recycling the
    whole supervisor, try the lightweight `/health` endpoint over loopback.
    """
    attempts = max(1, int(os.getenv("FLASK_HTTP_HEALTH_ATTEMPTS", "2")))
    timeout_seconds = max(1.0, float(os.getenv("FLASK_HTTP_HEALTH_TIMEOUT_SECS", "5")))
    retry_delay = max(0.05, float(os.getenv("FLASK_HTTP_HEALTH_RETRY_DELAY_SECS", "0.5")))
    return _probe_flask_health_endpoints(
        port,
        paths=("/health",),
        attempts=attempts,
        timeout_seconds=timeout_seconds,
        retry_delay=retry_delay,
        user_agent="clearancescout-watchdog/1.0",
    )


def _probe_flask_health_before_forced_restart(port: int) -> bool | None:
    """
    Run a slower confirmation sweep before forcing a full supervisor re-exec.

    This specifically protects against false positives where the listener and
    Flask thread remain alive but local probes time out during a temporary
    saturation window.
    """
    attempts = max(1, int(os.getenv("FLASK_HTTP_HEALTH_GRACE_ATTEMPTS", "3")))
    timeout_seconds = max(2.0, float(os.getenv("FLASK_HTTP_HEALTH_GRACE_TIMEOUT_SECS", "10")))
    retry_delay = max(0.1, float(os.getenv("FLASK_HTTP_HEALTH_GRACE_RETRY_DELAY_SECS", "1.0")))
    return _probe_flask_health_endpoints(
        port,
        paths=("/health", "/ready", "/ping"),
        attempts=attempts,
        timeout_seconds=timeout_seconds,
        retry_delay=retry_delay,
        user_agent="clearancescout-watchdog-grace/1.0",
    )


def _mark_flask_health_success() -> None:
    global _last_flask_health_success_monotonic
    _last_flask_health_success_monotonic = time.monotonic()


def _flask_recent_success_is_fresh(max_age_seconds: float) -> tuple[bool, str]:
    age = max(0.0, time.monotonic() - _last_flask_health_success_monotonic)
    return age <= max_age_seconds, f"last successful Flask probe age={age:.0f}s"


def _port_has_listener_via_lsof(port: int) -> bool | None:
    """
    Best-effort confirmation that something is still listening on the port.

    This avoids re-execing the supervisor immediately when the socket listener
    exists but is momentarily slow to accept loopback probes.
    """
    global _port_listener_lookup_available

    if _port_listener_lookup_available is False:
        return None

    try:
        proc = subprocess.run(
            ["lsof", "-nPiTCP:%s" % port, "-sTCP:LISTEN"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except FileNotFoundError:
        _port_listener_lookup_available = False
        return None
    except PermissionError:
        return None
    except Exception:
        logger.exception("Failed to inspect listener state for port %s via lsof", port)
        return None

    _port_listener_lookup_available = True
    if proc.returncode == 0:
        return True
    if proc.returncode == 1:
        return False
    logger.warning(
        "Listener lookup for port %s returned exit code %s: %s",
        port,
        proc.returncode,
        (proc.stderr or "").strip()[:300],
    )
    return None


def _request_process_restart(reason: str) -> None:
    global _restart_reason
    if _restart_requested.is_set():
        return
    _restart_reason = reason
    _restart_requested.set()
    logger.error("Supervisor restart requested: %s", reason)
    _shutdown_event.set()


def _get_watchlist_health_snapshot() -> dict | None:
    module = _bot_module
    getter = getattr(module, "get_watchlist_health", None) if module is not None else None
    if not callable(getter):
        return None
    try:
        snapshot = getter()
    except Exception:
        logger.exception("Failed to read watchlist health snapshot from bot module")
        return None
    return snapshot if isinstance(snapshot, dict) else None


def _watchlist_heartbeat_is_fresh(max_age_seconds: float) -> tuple[bool, str | None]:
    """
    Treat a fresh watchlist heartbeat as evidence the supervisor is still making progress.

    This prevents the Flask watchdog from forcing a full bot restart when the
    embedded HTTPS listener is sluggish on loopback but the watchlist loop is
    still completing work normally.
    """
    snapshot = _get_watchlist_health_snapshot()
    if not snapshot or not snapshot.get("supervision_enabled"):
        return False, None

    updated_monotonic = snapshot.get("updated_monotonic")
    if not isinstance(updated_monotonic, (int, float)):
        return False, None

    age = time.monotonic() - float(updated_monotonic)
    if age > max_age_seconds:
        return False, None

    status = str(snapshot.get("status", "unknown"))
    watch_entries = snapshot.get("last_tick_watch_entries")
    unique_queries = snapshot.get("last_tick_unique_queries")
    return True, (
        f"watchlist heartbeat age={age:.0f}s status={status} "
        f"watch_entries={watch_entries} unique_queries={unique_queries}"
    )


def _watchlist_progress_is_fresh(max_age_seconds: float) -> tuple[bool, str | None]:
    """
    Prefer actual watchlist tick progress timestamps over generic status churn.

    The Flask watchdog should avoid recycling the whole supervisor while the
    watchlist loop is actively starting or completing ticks, even if the local
    HTTPS listener is temporarily too saturated to answer loopback probes.
    """
    snapshot = _get_watchlist_health_snapshot()
    if not snapshot or not snapshot.get("supervision_enabled"):
        return False, None

    candidates: list[tuple[str, float]] = []
    for key, label in (
        ("last_tick_completed_monotonic", "last_completed"),
        ("last_tick_started_monotonic", "last_started"),
        ("updated_monotonic", "updated"),
    ):
        value = snapshot.get(key)
        if isinstance(value, (int, float)):
            candidates.append((label, float(value)))

    if not candidates:
        return False, None

    label, newest = max(candidates, key=lambda item: item[1])
    age = time.monotonic() - newest
    if age > max_age_seconds:
        return False, None

    status = str(snapshot.get("status", "unknown"))
    watch_entries = snapshot.get("last_tick_watch_entries")
    unique_queries = snapshot.get("last_tick_unique_queries")
    return True, (
        f"watchlist progress {label} age={age:.0f}s status={status} "
        f"watch_entries={watch_entries} unique_queries={unique_queries}"
    )


def _watchlist_can_defer_flask_restart(
    max_age_seconds: float,
    sustained_outage_before_restart: float,
    outage_started_monotonic: float | None,
) -> tuple[bool, str | None]:
    """
    Allow watchlist progress to defer a Flask restart only for bounded outages.

    Watchlist ticks prove the bot process is alive, but they do not prove the
    embedded web origin is reachable. Once Flask has failed health checks for a
    sustained window, web availability takes priority.
    """
    watchlist_fresh, watchlist_detail = _watchlist_progress_is_fresh(max_age_seconds)
    if not watchlist_fresh:
        return False, watchlist_detail

    if outage_started_monotonic is None:
        return True, watchlist_detail

    outage_age = max(0.0, time.monotonic() - outage_started_monotonic)
    if outage_age < sustained_outage_before_restart:
        return True, f"{watchlist_detail}; Flask outage age={outage_age:.0f}s"

    return False, (
        f"Flask outage age={outage_age:.0f}s exceeded sustained restart threshold "
        f"{sustained_outage_before_restart:.0f}s despite {watchlist_detail}"
    )


def _force_supervisor_reexec(reason: str) -> None:
    logger.error("Force re-executing supervisor in-place: %s", reason)
    try:
        _cleanup_pid_file()
    except Exception:
        logger.exception("Failed to clean up pid file before forced re-exec")
    try:
        _release_single_instance_lock()
    except Exception:
        logger.exception("Failed to release single-instance lock before forced re-exec")
    os.execv(sys.executable, [sys.executable, os.path.abspath(__file__)])


def _force_supervisor_reexec_after_grace(reason: str, grace_seconds: float) -> None:
    """
    Give normal shutdown a brief window, then forcibly replace the process.

    `_request_process_restart()` sets `_shutdown_event` immediately, so using
    that same event as the grace-period waiter short-circuits the fallback
    re-exec path. Sleep on wall clock time instead.
    """
    deadline = time.monotonic() + max(0.0, grace_seconds)
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(0.5, remaining))
    _force_supervisor_reexec(reason)


def _watch_watchlist_health() -> None:
    check_interval = max(30.0, float(os.getenv("WATCHLIST_HEALTHCHECK_INTERVAL_SECS", "60")))
    stale_after = max(900.0, float(os.getenv("WATCHLIST_HEARTBEAT_TIMEOUT_SECS", "2400")))
    forced_reexec_grace = max(10.0, float(os.getenv("WATCHLIST_RESTART_GRACE_SECS", "20")))
    logger.info(
        "Watchlist watchdog started (interval=%.1fs stale_after=%.1fs forced_reexec_grace=%.1fs)",
        check_interval,
        stale_after,
        forced_reexec_grace,
    )

    while not _shutdown_event.wait(timeout=check_interval):
        snapshot = _get_watchlist_health_snapshot()
        if not snapshot or not snapshot.get("supervision_enabled"):
            continue

        updated_monotonic = snapshot.get("updated_monotonic")
        if not isinstance(updated_monotonic, (int, float)):
            continue

        age = time.monotonic() - float(updated_monotonic)
        if age < stale_after:
            continue

        status = snapshot.get("status", "unknown")
        watch_entries = snapshot.get("last_tick_watch_entries")
        unique_queries = snapshot.get("last_tick_unique_queries")
        last_error = snapshot.get("last_error")
        reason = (
            "Watchlist heartbeat stale for "
            f"{age:.0f}s (status={status}, watch_entries={watch_entries}, "
            f"unique_queries={unique_queries}, last_error={last_error or 'none'})"
        )
        logger.error(reason)
        _request_process_restart(reason)
        _force_supervisor_reexec_after_grace(reason, forced_reexec_grace)
        return


def _watch_flask_health(port: int) -> None:
    check_interval = max(5.0, float(os.getenv("FLASK_HEALTHCHECK_INTERVAL_SECS", "30")))
    unhealthy_checks_needed = max(2, int(os.getenv("FLASK_HEALTHCHECK_FAILURES", "3")))
    degraded_checks_needed = max(
        unhealthy_checks_needed + 4,
        int(os.getenv("FLASK_DEGRADED_HEALTHCHECK_FAILURES", str(unhealthy_checks_needed * 4))),
    )
    forced_reexec_grace = max(10.0, float(os.getenv("FLASK_RESTART_GRACE_SECS", "20")))
    sustained_outage_before_restart = max(
        degraded_checks_needed * check_interval,
        float(os.getenv("FLASK_SUSTAINED_OUTAGE_SECS", "300")),
    )
    watchlist_freshness_grace = max(
        check_interval * 3,
        float(os.getenv("FLASK_WATCHLIST_HEARTBEAT_GRACE_SECS", "900")),
    )
    unhealthy_checks = 0
    degraded_checks = 0
    degraded_started_monotonic: float | None = None

    logger.info(
        "Flask watchdog started (port=%s interval=%.1fs failures=%s degraded_failures=%s forced_reexec_grace=%.1fs watchlist_grace=%.1fs sustained_outage_restart=%.1fs)",
        port,
        check_interval,
        unhealthy_checks_needed,
        degraded_checks_needed,
        forced_reexec_grace,
        watchlist_freshness_grace,
        sustained_outage_before_restart,
    )

    while not _shutdown_event.wait(timeout=check_interval):
        flask_thread = _flask_thread
        if flask_thread is None:
            unhealthy_checks = 0
            continue

        if not flask_thread.is_alive():
            logger.warning("Flask server thread died; starting a replacement thread.")
            try:
                globals()["_flask_thread"] = _start_flask_thread()
                unhealthy_checks = 0
            except Exception:
                logger.exception("Failed to restart Flask server thread after watchdog detected a dead thread")
                _request_process_restart("Flask server thread died and could not be restarted")
                return
            continue

        endpoint_status = _probe_flask_health_endpoint(port)
        if endpoint_status is True:
            _mark_flask_health_success()
            if unhealthy_checks or degraded_checks:
                logger.info(
                    "Flask watchdog /health probe for port %s responded successfully; clearing failure counters.",
                    port,
                )
            unhealthy_checks = 0
            degraded_checks = 0
            degraded_started_monotonic = None
            continue
        if endpoint_status is None:
            continue

        status = _can_connect_local_port(port)
        if status is None:
            continue

        listener_present = _port_has_listener_via_lsof(port)
        if listener_present is True:
            degraded_checks += 1
            if degraded_started_monotonic is None:
                degraded_started_monotonic = time.monotonic()
            unhealthy_checks = 0
            logger.warning(
                "Flask watchdog saw failed loopback and /health probes for port %s, but a listener is still present (%s/%s)",
                port,
                degraded_checks,
                degraded_checks_needed,
            )
            if degraded_checks >= degraded_checks_needed:
                recent_success_fresh, recent_success_detail = _flask_recent_success_is_fresh(
                    sustained_outage_before_restart
                )
                if recent_success_fresh:
                    logger.warning(
                        "Deferring forced restart for port %s after %s degraded checks because %s.",
                        port,
                        degraded_checks,
                        recent_success_detail,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    continue
                watchlist_fresh, watchlist_detail = _watchlist_can_defer_flask_restart(
                    watchlist_freshness_grace,
                    sustained_outage_before_restart,
                    degraded_started_monotonic,
                )
                if watchlist_fresh:
                    logger.warning(
                        "Deferring forced restart for port %s after %s degraded checks because %s.",
                        port,
                        degraded_checks,
                        watchlist_detail,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    continue
                if watchlist_detail:
                    logger.warning(
                        "Not deferring forced restart for port %s after %s degraded checks: %s.",
                        port,
                        degraded_checks,
                        watchlist_detail,
                    )
                final_status = _probe_flask_health_before_forced_restart(port)
                if final_status is True:
                    _mark_flask_health_success()
                    logger.warning(
                        "Flask watchdog recovery check succeeded for port %s before forced restart; clearing degraded counters.",
                        port,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    degraded_started_monotonic = None
                    continue
                if final_status is None:
                    logger.warning(
                        "Flask watchdog could not complete the recovery check for port %s due to loopback restrictions; deferring restart and clearing degraded counters.",
                        port,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    continue
                watchlist_fresh, watchlist_detail = _watchlist_can_defer_flask_restart(
                    watchlist_freshness_grace,
                    sustained_outage_before_restart,
                    degraded_started_monotonic,
                )
                if watchlist_fresh:
                    logger.warning(
                        "Deferring forced restart for port %s after %s degraded checks because %s.",
                        port,
                        degraded_checks,
                        watchlist_detail,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    continue
                if watchlist_detail:
                    logger.warning(
                        "Not deferring forced restart for port %s after %s degraded checks: %s.",
                        port,
                        degraded_checks,
                        watchlist_detail,
                    )
                reason = (
                    f"Flask port {port} kept a listener but failed loopback and /health probes "
                    f"for {degraded_checks} consecutive checks"
                )
                _request_process_restart(reason)
                _force_supervisor_reexec_after_grace(reason, forced_reexec_grace)
                return
            continue

        if listener_present is None:
            degraded_checks += 1
            if degraded_started_monotonic is None:
                degraded_started_monotonic = time.monotonic()
            unhealthy_checks = 0
            logger.warning(
                "Flask watchdog saw failed loopback and /health probes for port %s while the Flask thread is still alive, "
                "but listener state could not be confirmed (%s/%s)",
                port,
                degraded_checks,
                degraded_checks_needed,
            )
            if degraded_checks >= degraded_checks_needed:
                recent_success_fresh, recent_success_detail = _flask_recent_success_is_fresh(
                    sustained_outage_before_restart
                )
                if recent_success_fresh:
                    logger.warning(
                        "Deferring forced restart for port %s after %s degraded checks with unknown listener state because %s.",
                        port,
                        degraded_checks,
                        recent_success_detail,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    continue
                watchlist_fresh, watchlist_detail = _watchlist_can_defer_flask_restart(
                    watchlist_freshness_grace,
                    sustained_outage_before_restart,
                    degraded_started_monotonic,
                )
                if watchlist_fresh:
                    logger.warning(
                        "Deferring forced restart for port %s after %s degraded checks with unknown listener state because %s.",
                        port,
                        degraded_checks,
                        watchlist_detail,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    continue
                if watchlist_detail:
                    logger.warning(
                        "Not deferring forced restart for port %s after %s degraded checks with unknown listener state: %s.",
                        port,
                        degraded_checks,
                        watchlist_detail,
                    )
                final_status = _probe_flask_health_before_forced_restart(port)
                if final_status is True:
                    _mark_flask_health_success()
                    logger.warning(
                        "Flask watchdog recovery check succeeded for port %s before forced restart; clearing degraded counters.",
                        port,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    degraded_started_monotonic = None
                    continue
                if final_status is None:
                    logger.warning(
                        "Flask watchdog could not complete the recovery check for port %s due to loopback restrictions; deferring restart and clearing degraded counters.",
                        port,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    continue
                watchlist_fresh, watchlist_detail = _watchlist_can_defer_flask_restart(
                    watchlist_freshness_grace,
                    sustained_outage_before_restart,
                    degraded_started_monotonic,
                )
                if watchlist_fresh:
                    logger.warning(
                        "Deferring forced restart for port %s after %s degraded checks with unknown listener state because %s.",
                        port,
                        degraded_checks,
                        watchlist_detail,
                    )
                    degraded_checks = 0
                    unhealthy_checks = 0
                    continue
                if watchlist_detail:
                    logger.warning(
                        "Not deferring forced restart for port %s after %s degraded checks with unknown listener state: %s.",
                        port,
                        degraded_checks,
                        watchlist_detail,
                    )
                reason = (
                    f"Flask port {port} thread stayed alive but loopback probes failed "
                    f"for {degraded_checks} consecutive checks and listener state was unavailable"
                )
                _request_process_restart(reason)
                _force_supervisor_reexec_after_grace(reason, forced_reexec_grace)
                return
            continue

        unhealthy_checks += 1
        degraded_checks = 0
        degraded_started_monotonic = None
        logger.warning(
            "Flask watchdog health check failed for port %s (%s/%s)",
            port,
            unhealthy_checks,
            unhealthy_checks_needed,
        )
        if unhealthy_checks >= unhealthy_checks_needed:
            reason = f"Flask port {port} remained unavailable for {unhealthy_checks} consecutive checks"
            _request_process_restart(reason)
            _force_supervisor_reexec_after_grace(reason, forced_reexec_grace)
            return


def graceful_shutdown(signum, frame):
    """Handle shutdown signals gracefully."""
    sig_name = signal.Signals(signum).name if hasattr(signal, 'Signals') else str(signum)
    logger.info(f"Received {sig_name}, initiating graceful shutdown...")

    # Signal Flask to stop
    _shutdown_event.set()

    # Close the bot (this will stop the event loop)
    try:
        if bot and not bot.is_closed():
            logger.info("Closing Discord bot...")
            import asyncio
            def _safe_getattr(obj, attr):
                try:
                    return getattr(obj, attr)
                except Exception:
                    return None
            loop = None
            for candidate in (
                _safe_getattr(bot, "loop"),
                _safe_getattr(_safe_getattr(bot, "_connection"), "loop"),
                _safe_getattr(_safe_getattr(bot, "http"), "loop"),
            ):
                if candidate is None:
                    continue
                if candidate.__class__.__name__ in {"_LoopSentinel", "_MissingSentinel"}:
                    continue
                if hasattr(candidate, "is_running") and hasattr(candidate, "call_soon_threadsafe"):
                    loop = candidate
                    break
            if loop and loop.is_running():
                asyncio.run_coroutine_threadsafe(bot.close(), loop)
            else:
                logger.info("Discord bot loop is not active; no async close needed")
    except Exception as e:
        logger.error(f"Error closing bot: {e}")

    logger.info("Shutdown complete")


def _is_transient_bot_network_error(exc: Exception) -> bool:
    """
    Detect startup/login failures that are safe to retry without killing the app.

    The bot log showed a DNS resolution failure against discord.com which currently
    tears down the whole process. Treat only clear network/bootstrap issues as
    retryable so genuine code bugs still fail loudly.
    """
    retry_markers = (
        "cannot connect to host discord.com",
        "temporary failure in name resolution",
        "nodename nor servname provided",
        "name or service not known",
        "getaddrinfo failed",
        "server disconnected",
        "connection reset by peer",
        "network is unreachable",
    )

    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, (socket.gaierror, TimeoutError, OSError, ConnectionError)):
            return True
        message = f"{type(current).__name__}: {current}".lower()
        if any(marker in message for marker in retry_markers):
            return True
        current = current.__cause__ or current.__context__
    return False


def _discord_network_preflight(host: str = "discord.com", port: int = 443) -> tuple[bool, str]:
    """
    Confirm the runtime can both resolve and reach Discord before calling bot.run().

    When the host machine temporarily loses DNS or outbound connectivity, calling
    into discord.py just burns a full startup attempt and forces an unnecessary
    bot reload on the next retry. A small preflight keeps the service in a clean
    degraded state until networking returns.
    """
    def _connect_target(
        family: int,
        socktype: int,
        proto: int,
        sockaddr,
    ) -> tuple[bool, str]:
        global _discord_preflight_last_success
        sock = None
        try:
            sock = socket.socket(family, socktype, proto)
            sock.settimeout(3.0)
            sock.connect(sockaddr)
            _discord_preflight_last_success = (
                time.monotonic(),
                (family, socktype, proto, sockaddr),
            )
            return True, f"resolved and reached {host}:{port} via {sockaddr[0]}"
        except Exception as exc:
            return False, str(exc)
        finally:
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass

    try:
        addrinfo = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except Exception as exc:
        if _discord_preflight_last_success is not None:
            last_success_at, cached_target = _discord_preflight_last_success
            if (time.monotonic() - last_success_at) <= _DISCORD_PREFLIGHT_CACHE_TTL_SECONDS:
                ok, message = _connect_target(*cached_target)
                if ok:
                    cached_sockaddr = cached_target[3]
                    return True, (
                        f"dns lookup failed for {host}:{port} ({exc}); "
                        f"reused cached Discord endpoint {cached_sockaddr[0]}"
                    )
                return False, (
                    f"dns lookup failed for {host}:{port}: {exc}; "
                    f"cached endpoint retry also failed: {message}"
                )
        return False, f"dns lookup failed for {host}:{port}: {exc}"

    last_error: Exception | None = None
    for family, socktype, proto, _, sockaddr in addrinfo:
        ok, message = _connect_target(family, socktype, proto, sockaddr)
        if ok:
            return True, message
        last_error = OSError(message)
    return False, f"tcp connect failed for {host}:{port}: {last_error}"


def _is_dns_preflight_failure(reason: str) -> bool:
    lowered = reason.lower()
    return lowered.startswith("dns lookup failed for ") or "getaddrinfo failed" in lowered


def _write_pid_file() -> None:
    try:
        PID_FILE.write_text(f"{os.getpid()}\n", encoding="utf-8")
    except Exception:
        logger.exception("Failed to write pid file at %s", PID_FILE)


def _refresh_runtime_control_files() -> None:
    """
    Keep the control files aligned with the active supervisor PID.

    Writing the PID file is always safe. The lock file is refreshed only when
    the canonical `main.lock` path still points at the inode currently locked
    by this process; otherwise a rename/replacement has happened and blindly
    rewriting the path could clobber another supervisor's lock file.
    """
    _write_pid_file()

    lock_handle = _lock_handle
    if lock_handle is None:
        return

    try:
        active_inode = os.fstat(lock_handle.fileno()).st_ino
    except Exception:
        logger.exception("Failed to inspect active single-instance lock inode")
        return

    try:
        current_inode = LOCK_FILE.stat().st_ino
    except FileNotFoundError:
        logger.error(
            "Single-instance lock path %s disappeared while PID %s still holds a lock inode.",
            LOCK_FILE,
            os.getpid(),
        )
        return
    except Exception:
        logger.exception("Failed to stat single-instance lock path at %s", LOCK_FILE)
        return

    if current_inode != active_inode:
        logger.error(
            "Single-instance lock path %s no longer points at the active lock inode "
            "(path inode=%s active inode=%s pid=%s).",
            LOCK_FILE,
            current_inode,
            active_inode,
            os.getpid(),
        )
        return

    try:
        lock_handle.seek(0)
        lock_handle.truncate()
        lock_handle.write(f"{os.getpid()}\n")
        lock_handle.flush()
    except Exception:
        logger.exception("Failed to refresh single-instance lock file at %s", LOCK_FILE)


def _cleanup_pid_file() -> None:
    try:
        if PID_FILE.exists():
            raw = PID_FILE.read_text(encoding="utf-8").strip()
            if raw == str(os.getpid()):
                PID_FILE.unlink()
    except FileNotFoundError:
        pass
    except Exception:
        logger.exception("Failed to clean up pid file at %s", PID_FILE)


def _acquire_single_instance_lock() -> bool:
    global _lock_handle
    try:
        lock_handle = LOCK_FILE.open("a+", encoding="utf-8")
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock_handle.seek(0)
        lock_handle.truncate()
        lock_handle.write(f"{os.getpid()}\n")
        lock_handle.flush()
        _lock_handle = lock_handle
        return True
    except BlockingIOError:
        logger.info("Another main.py instance is already running; skipping duplicate launch.")
        return False
    except Exception:
        logger.exception("Failed to acquire single-instance lock at %s", LOCK_FILE)
        return False


def _release_single_instance_lock() -> None:
    global _lock_handle
    lock_handle = _lock_handle
    _lock_handle = None
    if lock_handle is None:
        return
    try:
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
    except Exception:
        logger.exception("Failed to release single-instance lock at %s", LOCK_FILE)
    try:
        lock_handle.close()
    except Exception:
        logger.exception("Failed to close single-instance lock handle at %s", LOCK_FILE)


def _current_lock_owner_pid() -> int | None:
    try:
        raw = LOCK_FILE.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None
    except Exception:
        logger.exception("Failed to read single-instance lock state from %s", LOCK_FILE)
        return None
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        logger.warning("Ignoring invalid lock owner value in %s: %r", LOCK_FILE, raw)
        return None


def _still_owns_single_instance_lock() -> bool:
    """
    Detect stale duplicate supervisors that are still running after losing ownership.

    The bot log has shown overlapping retry loops under different logger names,
    which strongly suggests an older supervisor can remain alive after a newer
    one takes over. Exiting the stale loop keeps only the current owner active.
    """
    owner_pid = _current_lock_owner_pid()
    if owner_pid is None or owner_pid == os.getpid():
        return True
    logger.error(
        "Detected single-instance lock ownership moved to PID %s; stopping stale supervisor PID %s.",
        owner_pid,
        os.getpid(),
    )
    return False


def main():
    global _flask_thread, _flask_watchdog_thread, _watchlist_watchdog_thread, _crash_log_handle

    if not _acquire_in_process_supervisor_guard():
        return
    other_supervisors = _wait_for_control_file_supervisors_to_clear(
        _STARTUP_CONTROL_FILE_GRACE_SECONDS
    )
    if other_supervisors:
        details = ", ".join(f"pid={pid} via {path.name}" for pid, path in other_supervisors)
        logger.error(
            "Refusing to start a duplicate supervisor; discovered live main.py process(es) "
            "from control files: %s",
            details,
        )
        _release_in_process_supervisor_guard()
        return
    if _STARTUP_CONTROL_FILE_GRACE_SECONDS > 0:
        logger.info(
            "Startup control-file grace window complete (%.1fs); no competing supervisors remain.",
            _STARTUP_CONTROL_FILE_GRACE_SECONDS,
        )
    if not _acquire_single_instance_lock():
        _release_in_process_supervisor_guard()
        return

    _configure_fault_logging()

    # config.py requires PORT to be set, so this fallback is unreachable in
    # practice; it read 8023 (one deployment's router forward) while
    # flask_app's other PORT read and .env.example both said 5000.
    flask_port = int(os.getenv("PORT_HTTPS", os.getenv("PORT", "5000")))
    try:
        other_pid, other_cmd = _find_listening_pid(flask_port)
        if other_pid is not None and other_pid != os.getpid():
            logger.error(
                "Port %s is already owned by PID %s (%s); refusing to start a duplicate supervisor.",
                flask_port,
                other_pid,
                other_cmd or "unknown command",
            )
            return

        _load_flask_runtime()
        _load_bot_runtime()

        _refresh_runtime_control_files()
        logger.info("=" * 60)
        logger.info("Starting Clearance Scout")
        logger.info("=" * 60)
        logger.info("Supervisor PID: %s", os.getpid())
        logger.info("Discord maintenance mode: %s", "ON" if BOT_MAINTENANCE_MODE == "1" else "OFF")

        # Register signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, graceful_shutdown)
        signal.signal(signal.SIGTERM, graceful_shutdown)

        # Start Flask in a daemon thread
        # Daemon=True means it will be killed when the main thread (bot) exits
        _flask_thread = _start_flask_thread()

        # Wait for Flask to bind its port (up to 10s) instead of a fixed sleep.
        _flask_ready = _wait_for_flask_ready(flask_port, timeout_seconds=10.0)
        if _flask_ready is True:
            logger.info("Flask server is accepting connections on port %s", flask_port)
        else:
            other_pid, other_cmd = _find_listening_pid(flask_port)
            if other_pid is not None and other_pid != os.getpid():
                logger.error(
                    "Flask startup aborted: port %s is being served by PID %s (%s).",
                    flask_port,
                    other_pid,
                    other_cmd or "unknown command",
                )
                return
            if _flask_thread and not _flask_thread.is_alive():
                bind_failure = _get_flask_terminal_startup_error()
                if bind_failure and "permission denied while binding flask port" in bind_failure.lower():
                    logger.error(
                        "Flask startup could not bind port %s (%s); continuing in bot-only mode.",
                        flask_port,
                        bind_failure,
                    )
                    _flask_thread = None
                else:
                    logger.error(
                        "Flask server thread exited before port %s became ready%s; stopping supervisor.",
                        flask_port,
                        f" ({bind_failure})" if bind_failure else "",
                    )
                    return
            elif _flask_ready is None:
                logger.warning(
                    "Flask readiness on port %s could not be verified because loopback probes are blocked; continuing",
                    flask_port,
                )
            if _flask_thread is not None:
                logger.warning("Flask server not responding on port %s after 10s — continuing anyway", flask_port)

        if _flask_thread is not None:
            _flask_watchdog_thread = threading.Thread(
                target=_watch_flask_health,
                args=(flask_port,),
                name="FlaskWatchdog",
                daemon=True,
            )
            _flask_watchdog_thread.start()
        else:
            logger.warning("Flask watchdog not started because Flask is unavailable in this runtime")
        _watchlist_watchdog_thread = threading.Thread(
            target=_watch_watchlist_health,
            name="WatchlistWatchdog",
            daemon=True,
        )
        _watchlist_watchdog_thread.start()

        # Run Discord bot in the main thread and retry transient startup/network
        # failures instead of taking down the whole service.
        bot_restart_count = 0
        bot_backoff = 5.0
        max_bot_backoff = 300.0
        reload_bot = False
        preflight_failure_streak = 0
        while not _shutdown_event.is_set():
            if not _still_owns_single_instance_lock():
                break
            try:
                ready, reason = _discord_network_preflight()
                if not ready:
                    preflight_failure_streak += 1
                    bot_restart_count += 1
                    force_login_after_failures = _DISCORD_PREFLIGHT_FORCE_RUN_AFTER_FAILURES
                    if _is_dns_preflight_failure(reason):
                        force_login_after_failures = min(
                            force_login_after_failures,
                            _DISCORD_PREFLIGHT_FORCE_LOGIN_AFTER_DNS_FAILURES,
                        )
                    if preflight_failure_streak < force_login_after_failures:
                        logger.warning(
                            "Discord bot preflight failed; delaying startup (attempt #%s) in %.1fs: %s",
                            bot_restart_count,
                            bot_backoff,
                            reason,
                        )
                        if _shutdown_event.wait(timeout=bot_backoff):
                            break
                        bot_backoff = min(max_bot_backoff, bot_backoff * 1.8)
                        continue
                    logger.warning(
                        "Discord bot preflight still failing after %s consecutive attempt(s); "
                        "trying a real Discord login anyway: %s",
                        preflight_failure_streak,
                        reason,
                    )
                else:
                    preflight_failure_streak = 0
                if reload_bot:
                    _load_bot_runtime(force_reload=True)
                    reload_bot = False
                logger.info("Starting Discord bot...")
                bot.run(TOKEN)
                if _shutdown_event.is_set():
                    break
                bot_restart_count += 1
                reload_bot = True
                logger.warning(
                    "Discord bot stopped unexpectedly; restarting (attempt #%s) in %.1fs",
                    bot_restart_count,
                    bot_backoff,
                )
            except KeyboardInterrupt:
                logger.info("Keyboard interrupt received")
                break
            except Exception as e:
                if not _is_transient_bot_network_error(e):
                    logger.exception(f"Bot crashed: {e}")
                    break
                bot_restart_count += 1
                reload_bot = True
                logger.warning(
                    "Discord bot hit a transient network/login failure; restarting "
                    "(attempt #%s) in %.1fs: %s",
                    bot_restart_count,
                    bot_backoff,
                    e,
                )
            if _shutdown_event.wait(timeout=bot_backoff):
                break
            bot_backoff = min(max_bot_backoff, bot_backoff * 1.8)
    finally:
        logger.info("Bot stopped, cleaning up...")
        _shutdown_event.set()

        # Wait for Flask thread to finish (with timeout)
        if _flask_thread and _flask_thread.is_alive():
            logger.info("Waiting for Flask thread to stop...")
            _flask_thread.join(timeout=5)

        _cleanup_pid_file()
        _release_single_instance_lock()
        _release_in_process_supervisor_guard()
        if _crash_log_handle is not None:
            try:
                _crash_log_handle.flush()
                _crash_log_handle.close()
            except Exception:
                logger.exception("Failed to close crash log handle at %s", CRASH_LOG_FILE)
            finally:
                _crash_log_handle = None
        logger.info("Goodbye!")

        if _restart_requested.is_set():
            logger.warning("Re-executing supervisor after cleanup: %s", _restart_reason)
            os.execv(sys.executable, [sys.executable, os.path.abspath(__file__)])


if __name__ == "__main__":
    main()
