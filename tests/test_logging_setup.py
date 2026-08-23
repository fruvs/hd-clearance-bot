"""
Tests for bounded logging.

Both entry points previously used ``logging.basicConfig(filename="bot.log")``
with no rotation. In the reference deployment that file reached 879 MB and the
per-event archive reached 6,773 files, neither bounded by anything but free
disk. A full disk takes the bot down hard, so these limits are load-bearing.
"""

import logging
import os
import time

import pytest

import logging_setup


@pytest.fixture(autouse=True)
def _reset_logging_state():
    """Each test gets a clean root logger and a fresh module guard."""
    root = logging.getLogger()
    saved_handlers, saved_level = list(root.handlers), root.level
    logging_setup._configured = False
    for handler in list(root.handlers):
        root.removeHandler(handler)
    yield
    for handler in list(root.handlers):
        root.removeHandler(handler)
    for handler in saved_handlers:
        root.addHandler(handler)
    root.setLevel(saved_level)
    logging_setup._configured = False


class TestConfigureLogging:
    def test_installs_a_rotating_handler(self, tmp_path, monkeypatch):
        monkeypatch.setenv("LOG_TO_CONSOLE", "0")
        logging_setup.configure_logging(log_file=str(tmp_path / "bot.log"))
        from logging.handlers import RotatingFileHandler
        assert any(isinstance(h, RotatingFileHandler) for h in logging.getLogger().handlers)

    def test_handler_has_a_finite_size_cap(self, tmp_path, monkeypatch):
        """The whole point: maxBytes must never be 0 (which means unbounded)."""
        monkeypatch.setenv("LOG_TO_CONSOLE", "0")
        logging_setup.configure_logging(log_file=str(tmp_path / "bot.log"))
        handler = next(h for h in logging.getLogger().handlers if hasattr(h, "maxBytes"))
        assert handler.maxBytes > 0
        assert handler.backupCount > 0

    def test_repeat_calls_do_not_duplicate_handlers(self, tmp_path, monkeypatch):
        """main.py imports bot.py; both configure. Records must not double up."""
        monkeypatch.setenv("LOG_TO_CONSOLE", "0")
        logging_setup.configure_logging(log_file=str(tmp_path / "bot.log"))
        first = len(logging.getLogger().handlers)
        logging_setup.configure_logging(log_file=str(tmp_path / "bot.log"))
        assert len(logging.getLogger().handlers) == first

    def test_force_reconfigures_without_stacking(self, tmp_path, monkeypatch):
        monkeypatch.setenv("LOG_TO_CONSOLE", "0")
        logging_setup.configure_logging(log_file=str(tmp_path / "bot.log"))
        first = len(logging.getLogger().handlers)
        logging_setup.configure_logging(log_file=str(tmp_path / "bot.log"), force=True)
        assert len(logging.getLogger().handlers) == first

    def test_rotation_actually_bounds_file_growth(self, tmp_path, monkeypatch):
        """Write far more than the cap and assert nothing exceeds it."""
        monkeypatch.setenv("LOG_TO_CONSOLE", "0")
        monkeypatch.setenv("LOG_MAX_BYTES", "2000")
        monkeypatch.setenv("LOG_BACKUP_COUNT", "2")
        target = tmp_path / "bot.log"
        logging_setup.configure_logging(log_file=str(target))
        log = logging.getLogger("growth-test")
        for i in range(500):
            log.info("x" * 100 + f" {i}")
        for handler in logging.getLogger().handlers:
            handler.flush()
        produced = list(tmp_path.glob("bot.log*"))
        assert produced, "no log files were written"
        # maxBytes is checked before the write, so a file can exceed it by one record.
        assert all(p.stat().st_size < 2000 * 3 for p in produced)
        assert len(produced) <= 3, "backupCount not honoured"

    def test_respects_log_level_env(self, tmp_path, monkeypatch):
        monkeypatch.setenv("LOG_TO_CONSOLE", "0")
        monkeypatch.setenv("LOG_LEVEL", "WARNING")
        logging_setup.configure_logging(log_file=str(tmp_path / "bot.log"))
        assert logging.getLogger().level == logging.WARNING

    def test_creates_missing_parent_directory(self, tmp_path, monkeypatch):
        monkeypatch.setenv("LOG_TO_CONSOLE", "0")
        nested = tmp_path / "a" / "b" / "bot.log"
        logging_setup.configure_logging(log_file=str(nested))
        logging.getLogger("dir-test").info("hello")
        for handler in logging.getLogger().handlers:
            handler.flush()
        assert nested.parent.is_dir()


class TestPruneLogArchive:
    def _make(self, directory, count, age_days=0):
        directory.mkdir(parents=True, exist_ok=True)
        made = []
        for i in range(count):
            p = directory / f"20260101_{i:06d}.log.gz"
            p.write_text("x")
            if age_days:
                old = time.time() - age_days * 86400
                os.utime(p, (old, old))
            made.append(p)
        return made

    def test_missing_directory_is_a_noop(self, tmp_path):
        assert logging_setup.prune_log_archive(tmp_path / "nope") == 0

    def test_enforces_file_count_cap(self, tmp_path):
        d = tmp_path / "logs"
        self._make(d, 50)
        logging_setup.prune_log_archive(d, max_files=10, max_age_days=0)
        assert len(list(d.glob("*.log.gz"))) == 10

    def test_removes_files_past_the_age_cap(self, tmp_path):
        d = tmp_path / "logs"
        self._make(d, 5, age_days=30)
        self._make(d / "recent", 0)
        fresh = d / "fresh.log.gz"
        fresh.write_text("x")
        logging_setup.prune_log_archive(d, max_files=0, max_age_days=14)
        remaining = {p.name for p in d.glob("*.log.gz")}
        assert remaining == {"fresh.log.gz"}

    def test_keeps_the_newest_when_capping(self, tmp_path):
        d = tmp_path / "logs"
        d.mkdir()
        older = d / "old.log.gz"; older.write_text("x")
        os.utime(older, (time.time() - 3600, time.time() - 3600))
        newer = d / "new.log.gz"; newer.write_text("x")
        logging_setup.prune_log_archive(d, max_files=1, max_age_days=0)
        assert newer.exists() and not older.exists()

    def test_preserves_gitkeep(self, tmp_path):
        d = tmp_path / "logs"
        d.mkdir()
        (d / ".gitkeep").write_text("")
        self._make(d, 20)
        logging_setup.prune_log_archive(d, max_files=1, max_age_days=0)
        assert (d / ".gitkeep").exists()

    def test_returns_number_removed(self, tmp_path):
        d = tmp_path / "logs"
        self._make(d, 30)
        assert logging_setup.prune_log_archive(d, max_files=10, max_age_days=0) == 20

    def test_under_cap_removes_nothing(self, tmp_path):
        d = tmp_path / "logs"
        self._make(d, 5)
        assert logging_setup.prune_log_archive(d, max_files=100, max_age_days=0) == 0
