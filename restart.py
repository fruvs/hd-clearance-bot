import os
import sys
import signal
import subprocess
import time
from pathlib import Path

import psutil

BOT_SCRIPT = "main.py"
PID_FILE = Path(__file__).with_name("main.pid")
LOCK_FILE = Path(__file__).with_name("main.lock")
STALE_LOCK_GLOB = f"{LOCK_FILE.name}.stale.*"
TERM_WAIT_SECONDS = 15.0
POLL_INTERVAL_SECONDS = 0.25


def _read_pid_path(path: Path):
    try:
        raw = path.read_text(encoding="utf-8").strip()
        return int(raw) if raw else None
    except (FileNotFoundError, ValueError):
        return None


def _read_pid_file():
    return _read_pid_path(PID_FILE)


def _read_lock_pid():
    return _read_pid_path(LOCK_FILE)


def _iter_control_pid_paths():
    yield PID_FILE
    yield LOCK_FILE
    for path in sorted(LOCK_FILE.parent.glob(STALE_LOCK_GLOB)):
        yield path


def _remove_pid_file_if_matches(pid: int) -> None:
    try:
        raw = PID_FILE.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return
    except Exception:
        return
    if raw != str(pid):
        return
    try:
        PID_FILE.unlink()
    except FileNotFoundError:
        pass
    except Exception:
        pass


def _pid_is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except PermissionError:
        # The PID exists, but may belong to another user's process.
        return True
    except OSError:
        return False


def _pid_cmdline(pid: int) -> list[str] | None:
    try:
        return psutil.Process(pid).cmdline()
    except (psutil.NoSuchProcess, psutil.ZombieProcess):
        return None
    except (psutil.AccessDenied, PermissionError, OSError):
        return None


def _pid_matches_bot_script(pid: int) -> bool:
    cmdline = _pid_cmdline(pid)
    return bool(cmdline and BOT_SCRIPT in " ".join(cmdline))


def find_bot_processes():
    """Find all running main.py process IDs."""
    found = set()
    try:
        for proc in psutil.process_iter(attrs=["pid", "cmdline"]):
            try:
                cmdline = proc.info["cmdline"]
                if cmdline and BOT_SCRIPT in " ".join(cmdline):
                    found.add(proc.pid)
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue
    except (psutil.AccessDenied, PermissionError, OSError):
        pass
    for path in _iter_control_pid_paths():
        pid = _read_pid_path(path)
        if not pid:
            continue
        if _pid_matches_bot_script(pid):
            found.add(pid)
            continue
        if path == PID_FILE and not _pid_is_running(pid):
            _remove_pid_file_if_matches(pid)
    found.discard(os.getpid())
    return sorted(found)


def _wait_for_exit(pid: int, timeout_seconds: float) -> bool:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        if not _pid_is_running(pid):
            return True
        time.sleep(POLL_INTERVAL_SECONDS)
    return not _pid_is_running(pid)

def restart_bot():
    """Stops main.py and restarts it."""
    pids = find_bot_processes()
    for pid in pids:
        print(f"Stopping main.py (PID: {pid})...")
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            _remove_pid_file_if_matches(pid)
        except PermissionError:
            print(
                f"ERROR: Permission denied while signaling verified {BOT_SCRIPT} PID {pid}.",
                file=sys.stderr,
            )
            sys.exit(1)
    still_running = [pid for pid in pids if not _wait_for_exit(pid, TERM_WAIT_SECONDS)]
    if still_running:
        joined = ", ".join(str(pid) for pid in still_running)
        print(
            "ERROR: Refusing to launch a replacement while the previous main.py "
            f"instance is still running: {joined}",
            file=sys.stderr,
        )
        sys.exit(1)

    script_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), BOT_SCRIPT)
    if not os.path.isfile(script_path):
        print(f"ERROR: {script_path} not found", file=sys.stderr)
        sys.exit(1)

    print("Restarting main.py...")
    subprocess.Popen(
        [sys.executable, script_path],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

if __name__ == "__main__":
    restart_bot()
