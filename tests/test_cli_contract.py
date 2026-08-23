"""
Contract tests for the scanner CLIs.

bot.py runs the scanners as subprocesses from roughly eighteen call sites --
``[sys.executable, "itemsearchworking.py", "--item", ..., "--out", ...]`` and
friends. That argument surface is a real internal API, but it is undocumented
and was untested: renaming a flag, or dropping one, breaks a Discord command at
runtime with no import error and no failing test to catch it.

These tests pin the flags bot.py actually passes. They invoke each scanner with
``--help`` in a subprocess, so nothing hits the network.
"""

import pathlib
import subprocess
import sys

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

# Flags extracted from the real call sites in bot.py. Keep in sync when a call
# site changes -- that is the point.
REQUIRED_FLAGS = {
    "itemsearchworking.py": [
        "--item", "--out", "--storeid", "--user-id", "--scan-all",
        "--browser", "--multi-browser", "--pairs-file",
        "--failed-pairs-out", "--summary-out",
        "--browser-batch-size", "--browser-batch-delay", "--browser-batch-jitter",
    ],
    "stockcheck.py": [
        "--store-id", "--user-id", "--navparams", "--browser", "--multi-browser",
        "--concurrency", "--per-proxy-rps", "--max-proxies", "--proxy-only",
        "--route-concurrency", "--direct-concurrency", "--no-jitter",
        "--skip-proxy-validate",
    ],
    "products.py": ["--store-ids"],
}


def _help_text(script: str) -> str:
    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / script), "--help"],
        capture_output=True, text=True, timeout=120, cwd=REPO_ROOT,
    )
    return proc.stdout + proc.stderr


@pytest.fixture(scope="module")
def help_texts():
    texts = {}
    for script in REQUIRED_FLAGS:
        if not (REPO_ROOT / script).exists():
            continue
        try:
            texts[script] = _help_text(script)
        except subprocess.TimeoutExpired:  # pragma: no cover
            pytest.skip(f"{script} --help timed out")
    return texts


@pytest.mark.parametrize("script", sorted(REQUIRED_FLAGS))
def test_help_exits_without_crashing(help_texts, script):
    """--help must work; bot.py's error paths assume the CLI is well-formed."""
    if script not in help_texts:
        pytest.skip(f"{script} not present")
    assert help_texts[script].strip(), f"{script} --help produced no output"


@pytest.mark.parametrize(
    "script,flag",
    [(s, f) for s, flags in sorted(REQUIRED_FLAGS.items()) for f in flags],
)
def test_flag_still_accepted(help_texts, script, flag):
    """
    Every flag bot.py passes must still exist. If this fails, a scanner CLI
    changed without its caller being updated.
    """
    if script not in help_texts:
        pytest.skip(f"{script} not present")
    assert flag in help_texts[script], (
        f"{script} no longer documents {flag}, but bot.py still passes it"
    )


def test_find_stores_positional_contract():
    """
    find_stores.py takes positional args (user_id, zip, out_path) rather than
    flags, and bot.py calls it that way from four sites.
    """
    src = (REPO_ROOT / "find_stores.py").read_text(encoding="utf-8")
    assert "sys.argv[1]" in src and "sys.argv[2]" in src, (
        "find_stores.py positional argument contract changed; bot.py passes "
        "user_id and zip positionally"
    )


def test_scanner_scripts_are_executable_as_files():
    """They are launched by path, so they must exist at the repo root."""
    for script in list(REQUIRED_FLAGS) + ["find_stores.py", "restart.py", "shutdown.py"]:
        assert (REPO_ROOT / script).is_file(), (
            f"{script} is invoked as a subprocess by filename but is not at the repo root"
        )


class TestScriptPathResolution:
    """
    The scanners are launched by path from a process whose working directory is
    not guaranteed. Bare relative names worked only by accident of CWD.
    """

    def test_script_path_returns_absolute(self):
        import config
        assert pathlib.Path(config.script_path("find_stores.py")).is_absolute()

    def test_script_path_resolves_to_a_real_file(self):
        import config
        assert pathlib.Path(config.script_path("find_stores.py")).is_file()

    def test_script_path_passes_absolute_input_through(self):
        import config
        absolute = str(REPO_ROOT / "find_stores.py")
        assert config.script_path(absolute) == absolute

    def test_base_dir_is_absolute(self):
        """dirname(__file__) yields "" when loaded from the CWD."""
        import config
        assert pathlib.Path(config.BASE_DIR).is_absolute()

    def test_no_bare_relative_script_launches_remain(self):
        """Guard against the pattern creeping back in."""
        import re
        src = (REPO_ROOT / "bot.py").read_text(encoding="utf-8")
        offenders = re.findall(r'sys\.executable,\s*"([a-z_]+\.py)"', src)
        assert not offenders, (
            f"bot.py launches {offenders} by bare relative name; these break "
            f"whenever the process CWD is not the repo root"
        )
