#!/usr/bin/env python3
"""
Centralised logging configuration.

``main.py`` and ``bot.py`` both called ``logging.basicConfig(filename="bot.log")``
with no rotation. In the reference deployment that single file reached 879 MB,
and the per-event archive directory reached 6,773 files. Neither is bounded by
anything except free disk, and a full disk takes the bot down hard.

Everything here is env-tunable so an operator can size it for the host:

===============================  =========  ==============================
Variable                         Default    Meaning
===============================  =========  ==============================
``LOG_FILE``                     bot.log    Main log path
``LOG_LEVEL``                    INFO       Root level
``LOG_MAX_BYTES``                50000000   Rotate at ~50 MB
``LOG_BACKUP_COUNT``             5          Keep N rotations (~300 MB cap)
``LOG_TO_CONSOLE``               1          Also log to stdout
``LOG_ARCHIVE_MAX_FILES``        2000       Cap on logs/ archive entries
``LOG_ARCHIVE_MAX_AGE_DAYS``     14         Age cap on logs/ archive entries
===============================  =========  ==============================
"""

from __future__ import annotations

import logging
import os
import sys
import time
from logging.handlers import RotatingFileHandler
from pathlib import Path

DEFAULT_FORMAT = "%(asctime)s - %(levelname)s - %(name)s - %(message)s"

_configured = False


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_bool(name: str, default: bool = True) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"0", "false", "no", ""}


def configure_logging(
    *,
    log_file: str | None = None,
    level: int | str | None = None,
    fmt: str = DEFAULT_FORMAT,
    force: bool = False,
) -> logging.Logger:
    """
    Install a size-bounded root file handler plus an optional console handler.

    Safe to call from more than one module: the second call is a no-op unless
    ``force`` is set, so ``main.py`` importing ``bot.py`` does not end up with
    duplicated handlers writing every record twice.
    """
    global _configured
    root = logging.getLogger()
    if _configured and not force:
        return root

    # Anchor a relative log path to the repo, not to the process CWD. The
    # default "bot.log" otherwise lands wherever the launcher happened to start
    # -- so the log you tail and the log the bot writes are different files, or
    # the open fails outright on a read-only working directory.
    log_path = Path(log_file or os.getenv("LOG_FILE", "bot.log"))
    if not log_path.is_absolute():
        log_path = Path(__file__).resolve().parent / log_path
    if log_path.parent and str(log_path.parent) not in ("", "."):
        log_path.parent.mkdir(parents=True, exist_ok=True)

    resolved_level = level if level is not None else os.getenv("LOG_LEVEL", "INFO")
    if isinstance(resolved_level, str):
        resolved_level = getattr(logging, resolved_level.strip().upper(), logging.INFO)
    root.setLevel(resolved_level)

    # Drop handlers we installed previously so repeated calls don't stack up.
    for existing in list(root.handlers):
        if getattr(existing, "_hd_managed", False):
            root.removeHandler(existing)
            existing.close()

    file_handler = RotatingFileHandler(
        log_path,
        maxBytes=_env_int("LOG_MAX_BYTES", 50 * 1024 * 1024),
        backupCount=_env_int("LOG_BACKUP_COUNT", 5),
        encoding="utf-8",
        delay=True,
    )
    file_handler.setLevel(resolved_level)
    file_handler.setFormatter(logging.Formatter(fmt))
    file_handler._hd_managed = True  # type: ignore[attr-defined]
    root.addHandler(file_handler)

    if _env_bool("LOG_TO_CONSOLE", True):
        console = logging.StreamHandler(sys.stdout)
        console.setLevel(resolved_level)
        console.setFormatter(logging.Formatter(fmt))
        console._hd_managed = True  # type: ignore[attr-defined]
        root.addHandler(console)

    _configured = True
    return root


def prune_log_archive(
    directory: str | os.PathLike = "logs",
    *,
    max_files: int | None = None,
    max_age_days: int | None = None,
    pattern: str = "*",
) -> int:
    """
    Trim the per-event archive directory, oldest first. Returns how many were
    removed.

    ``bot.log_event`` writes one gzipped file per event and nothing ever removed
    them; the reference deployment accumulated 6,773. Age is applied first, then
    the count cap.
    """
    max_files = max_files if max_files is not None else _env_int("LOG_ARCHIVE_MAX_FILES", 2000)
    max_age_days = (
        max_age_days if max_age_days is not None else _env_int("LOG_ARCHIVE_MAX_AGE_DAYS", 14)
    )

    base = Path(directory)
    if not base.is_dir():
        return 0

    try:
        entries = [p for p in base.glob(pattern) if p.is_file() and p.name != ".gitkeep"]
    except OSError:
        return 0

    removed = 0
    now = time.time()

    def _drop(path: Path) -> bool:
        try:
            path.unlink()
            return True
        except OSError:
            return False

    if max_age_days > 0:
        cutoff = now - (max_age_days * 86400)
        survivors = []
        for path in entries:
            try:
                too_old = path.stat().st_mtime < cutoff
            except OSError:
                continue
            if too_old and _drop(path):
                removed += 1
            else:
                survivors.append(path)
        entries = survivors

    if max_files > 0 and len(entries) > max_files:
        try:
            entries.sort(key=lambda p: p.stat().st_mtime)
        except OSError:
            return removed
        for path in entries[: len(entries) - max_files]:
            if _drop(path):
                removed += 1

    if removed:
        logging.getLogger(__name__).info("log archive: pruned %d file(s) from %s", removed, base)
    return removed
