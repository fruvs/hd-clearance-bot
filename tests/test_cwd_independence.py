"""
Nothing may depend on the process working directory.

ARCHITECTURE.md's first constraint is about this, and it keeps recurring because
the failure is invisible in development: the repo root *is* the CWD when you run
things by hand, so every relative path resolves and every test passes. Under
systemd -- or any launcher with its own WorkingDirectory, or a helper that
chdir's -- the same code reads a file that is not there.

It fails quietly, too. A missing proxies.txt is one warning line in a scanner
subprocess's log and a pool of zero, so every request goes out from a single IP.
A missing stores_by_state.json is an empty store cache. Neither raises.

Found by importing the package with CWD=/ , which is the cheapest possible
approximation of a systemd unit:

    bot.py       LOG_DIR = Path("logs")            -> OSError at import time
    bot.py       STORES_JSON_PATH                  -> empty store cache
    bot.py       open("stores_by_state.json") x3   -> raised on every command
    stockcheck   proxies.txt, nav_params.txt       -> silently no proxies
    products     proxies.txt                       -> silently no proxies
    find_stores  proxies.txt, uszips.csv           -> silently no proxies
    logging_setup LOG_FILE default "bot.log"       -> logs to the wrong file
"""

import os
import pathlib
import subprocess
import sys
import textwrap

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


def _run_from_root_dir(snippet: str) -> subprocess.CompletedProcess:
    """Execute `snippet` with CWD set somewhere that is not the repo."""
    env = {
        **os.environ,
        "TOKEN": "test-token",
        "PORT": "5000",
        "BASE_URL": "http://localhost:5000",
        "FLASK_SECRET_KEY": "t" * 32,
        "LOG_TO_CONSOLE": "0",
        "PYTHONPATH": str(REPO_ROOT),
    }
    program = f"import sys; sys.path.insert(0, {str(REPO_ROOT)!r})\n" + textwrap.dedent(snippet)
    return subprocess.run(
        [sys.executable, "-c", program],
        capture_output=True,
        text=True,
        cwd=os.path.sep,  # "/" on posix
        env=env,
        timeout=180,
    )


class TestModulesImportFromAnyDirectory:
    @pytest.mark.parametrize(
        "module",
        ["bot", "flask_app", "stockcheck", "products", "find_stores", "itemsearchworking", "utils"],
    )
    def test_import_succeeds_with_a_foreign_cwd(self, module):
        """bot.py raised OSError here: Path("logs").mkdir() on a read-only CWD."""
        result = _run_from_root_dir(f"import {module}")
        assert result.returncode == 0, (
            f"{module} failed to import with CWD=/ :\n{result.stderr[-1500:]}"
        )


class TestDataFilesResolveAbsolutely:
    def test_the_store_list_loads(self):
        result = _run_from_root_dir(
            "import bot; print(len(bot.get_stores_by_state()))"
        )
        assert result.returncode == 0, result.stderr[-1500:]
        assert int(result.stdout.strip().splitlines()[-1]) > 0

    @pytest.mark.parametrize(
        "module,attribute",
        [
            ("stockcheck", "DEFAULT_PROXY_FILE"),
            ("stockcheck", "NAVPARAMS_FILE"),
            ("products", "DEFAULT_PROXY_FILE"),
            ("find_stores", "PROXIES_FILE"),
            ("find_stores", "CSV_FILE"),
            ("bot", "STORES_JSON_PATH"),
        ],
    )
    def test_path_constant_is_absolute(self, module, attribute):
        result = _run_from_root_dir(
            f"import {module}, os; p = {module}.{attribute}; print(os.path.isabs(str(p)))"
        )
        assert result.returncode == 0, result.stderr[-1500:]
        assert result.stdout.strip().splitlines()[-1] == "True", (
            f"{module}.{attribute} is CWD-relative; it resolves only from the repo root"
        )

    def test_bot_log_dir_is_absolute(self):
        result = _run_from_root_dir("import bot, os; print(os.path.isabs(str(bot.LOG_DIR)))")
        assert result.returncode == 0, result.stderr[-1500:]
        assert result.stdout.strip().splitlines()[-1] == "True"


class TestNoRawRelativeOpens:
    """
    A static backstop for the pattern that caused this three times over:
    open()ing a bare data-file name instead of an absolute path.

    Parsed rather than grepped -- a substring search also matches the comments
    and docstrings that explain the bug, which makes the check fail the moment
    someone documents it.
    """

    DATA_FILES = frozenset(
        {"stores_by_state.json", "proxies.txt", "nav_params.txt", "uszips.csv", "watchlist.db"}
    )

    @pytest.mark.parametrize(
        "source_file",
        ["bot.py", "flask_app.py", "stockcheck.py", "products.py", "find_stores.py", "main.py"],
    )
    def test_no_bare_relative_open_of_a_data_file(self, source_file):
        import ast

        tree = ast.parse((REPO_ROOT / source_file).read_text(encoding="utf-8"))
        offenders = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
            if name != "open" or not node.args:
                continue
            first = node.args[0]
            if isinstance(first, ast.Constant) and first.value in self.DATA_FILES:
                offenders.append(f"line {node.lineno}: open({first.value!r})")

        assert not offenders, (
            f"{source_file} opens a data file by bare relative name:\n  "
            + "\n  ".join(offenders)
            + "\nResolve it against BASE_DIR / __file__ instead."
        )


class TestLoggingAnchorsItself:
    def test_a_relative_log_file_lands_in_the_repo(self):
        result = _run_from_root_dir(
            "import logging_setup, logging, os\n"
            "logging_setup.configure_logging(force=True)\n"
            "paths = [h.baseFilename for h in logging.getLogger().handlers "
            "         if hasattr(h, 'baseFilename')]\n"
            "print(all(os.path.isabs(p) for p in paths) and bool(paths))\n"
        )
        assert result.returncode == 0, result.stderr[-1500:]
        assert result.stdout.strip().splitlines()[-1] == "True"
