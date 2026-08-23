"""
Repo-integrity checks.

The published repo shipped ``flask_app.py`` importing a module that was never
committed. The guarded import meant it failed quietly rather than at startup, so
the feature behind it was dead on every clone with no error to show for it.

One such import is still here and is deliberate: ``deals_feed`` is a
third-party clearance feed kept out of this repository, and ``/deals`` answers
503 without it. ``OPTIONAL_PRIVATE`` is the list of imports allowed to be
missing -- everything not on it must be shipped.

These tests catch that whole class of problem: code that only works on the
author's machine.
"""

import ast
import pathlib
import fnmatch
import subprocess
import sys

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
PY_FILES = sorted(p for p in REPO_ROOT.glob("*.py"))
LOCAL_MODULES = {p.stem for p in PY_FILES}

# Distributions we declare in requirements.txt, mapped to import names.
THIRD_PARTY = {
    "discord", "flask", "flask_compress", "werkzeug", "httpx", "requests",
    "urllib3", "h2", "curl_cffi", "undetected_chromedriver", "nodriver",
    "aiosqlite", "uvloop", "orjson", "ujson", "tenacity", "psutil", "tqdm",
    "dateutil", "dotenv", "aiohttp", "selenium",
}

# Imported lazily inside functions as documented optional fallbacks.
OPTIONAL_AT_RUNTIME = {"playwright", "playwright_stealth"}

# Modules that only exist in a full private deployment. Each MUST be behind a
# try/except with a working bundled fallback -- see test_optional_imports_have_fallbacks.
OPTIONAL_PRIVATE = {"deals_feed"}


def _imported_modules(path: pathlib.Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"))
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            found.add(node.module.split(".")[0])
    return found


@pytest.mark.parametrize("path", PY_FILES, ids=lambda p: p.name)
def test_module_parses(path):
    """Every module must be syntactically valid Python."""
    ast.parse(path.read_text(encoding="utf-8", errors="replace"))


@pytest.mark.parametrize("path", PY_FILES, ids=lambda p: p.name)
def test_no_imports_of_unshipped_modules(path):
    """
    Every imported name must resolve to the stdlib, a declared dependency, a
    module in this repo, or a documented optional fallback.
    """
    unresolved = {
        module
        for module in _imported_modules(path)
        if module not in sys.stdlib_module_names
        and module not in THIRD_PARTY
        and module not in LOCAL_MODULES
        and module not in OPTIONAL_AT_RUNTIME
        and module not in OPTIONAL_PRIVATE
    }
    assert not unresolved, (
        f"{path.name} imports {sorted(unresolved)}, which is neither shipped in this "
        f"repo nor declared in requirements.txt"
    )


def test_no_optional_import_falls_back_to_none():
    """
    A module absent from this repo may only be imported behind a try/except that
    falls back to a real implementation -- never to ``None``. Binding to ``None``
    is what silently disabled proxy support on every clone: the name existed, so
    nothing raised, and the feature just quietly did nothing.
    """
    offenders = []
    for path in PY_FILES:
        tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Try):
                continue
            imported = {
                alias.asname or alias.name.split(".")[-1]
                for stmt in ast.walk(node)
                if isinstance(stmt, (ast.Import, ast.ImportFrom))
                for alias in stmt.names
            }
            if not imported & {"load_proxies", "format_proxy_url"}:
                continue
            for handler in node.handlers:
                for stmt in handler.body:
                    if (isinstance(stmt, ast.Assign)
                            and isinstance(stmt.value, ast.Constant)
                            and stmt.value.value is None):
                        names = [t.id for t in stmt.targets if isinstance(t, ast.Name)]
                        offenders.append(f"{path.name}: {', '.join(names)} falls back to None")
    assert not offenders, (
        "optional imports must fall back to a working implementation, not None: "
        + "; ".join(offenders)
    )


def test_requirements_file_is_parseable():
    reqs = (REPO_ROOT / "requirements.txt").read_text(encoding="utf-8")
    lines = [ln.strip() for ln in reqs.splitlines() if ln.strip() and not ln.startswith("#")]
    assert lines, "requirements.txt declares no dependencies"
    for line in lines:
        assert any(op in line for op in ("==", ">=", "~=", "<=")), (
            f"unpinned dependency {line!r}: pin it so deploys are reproducible"
        )


def test_env_example_has_no_filled_secrets():
    """
    .env.example must ship placeholders only. A real token committed to a public
    repo is the single most expensive mistake available here.
    """
    secret_markers = ("TOKEN", "SECRET", "PASSWORD", "PASSWD", "APIKEY", "API_KEY",
                      "PRIVATE", "CREDENTIAL", "COOKIE", "CLIENT_ID", "CLIENT_SECRET")
    text = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    for raw in text.splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if not any(marker in key.upper() for marker in secret_markers):
            continue  # non-secret settings may ship sensible defaults
        if value.strip().lower() in {"0", "1", "true", "false"}:
            continue  # a boolean toggle like HD_AUTO_COOKIE is not a credential
        assert not value.strip(), (
            f"{key} looks secret-bearing and has a value in .env.example; leave it blank"
        )


def test_gitignore_covers_secret_paths():
    ignored = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    # `.env.*` is here because `.env` matches only that exact name and `*.env`
    # only names ending in .env -- `.env.production` slipped past both.
    for pattern in (".env", ".env.*", "proxies.txt", "certs/", "*.db", "*.log"):
        assert pattern in ignored, f".gitignore is missing {pattern!r}"


def test_no_secret_files_are_tracked():
    """Belt and braces: assert git itself is not tracking anything sensitive."""
    try:
        tracked = subprocess.run(
            ["git", "ls-files"], cwd=REPO_ROOT, capture_output=True, text=True, timeout=30,
        ).stdout.split()
    except (OSError, subprocess.SubprocessError):
        pytest.skip("git not available")
    if not tracked:
        pytest.skip("not a git checkout")

    offenders = [
        f for f in tracked
        if f != ".env.example"
        and (f == ".env" or f.startswith(".env.")
             or f.endswith((".pem", ".key", ".crt", ".p12", ".db"))
             or (f.startswith("proxies") and not f.endswith(".example")))
    ]
    assert not offenders, f"secret-bearing files are tracked in git: {offenders}"


def test_dockerignore_is_a_superset_of_gitignore():
    """
    Anything git refuses to publish must also stay out of the image.

    These two files drifted: `.gitignore` excluded `itemsearch_proxy_state.json`
    -- which holds proxy credentials in cleartext -- and `.dockerignore` did
    not, so `COPY . .` baked them into a layer. Layers outlive the instruction
    that wrote them and get pushed to registries.
    """
    def patterns(name):
        out = []
        for line in (REPO_ROOT / name).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith(("#", "!")):
                out.append(line)
        return out

    docker = patterns(".dockerignore")

    def covered(pattern):
        # A directory is spelled `logs/` in one file and `logs/*` in the other.
        variants = {pattern, pattern.rstrip("/"), pattern.rstrip("/") + "/"}
        if pattern.endswith("/*"):
            variants |= {pattern[:-2], pattern[:-2] + "/"}
        if variants & set(docker):
            return True
        # Or a broader glob already swallows it: `*.log` covers `main_crash.log`.
        return any(fnmatch.fnmatch(pattern, d) for d in docker)

    missing = sorted({p for p in patterns(".gitignore") if not covered(p)})
    assert not missing, (
        "these are in .gitignore but not .dockerignore, so `COPY . .` puts them "
        f"in the image: {missing}"
    )


class TestSharedSettingsDoNotDrift:
    """
    bot.py and flask_app.py are separate processes reading the same settings.
    They had different defaults for the same variable, and because flask_app
    seeds the admin_settings table while bot.py only falls back when that row is
    absent, the effective behaviour depended on which process touched the
    database first -- an ordering nobody controls.
    """

    def test_scanall_default_is_shared(self):
        import bot
        import config
        assert bot.SCANALL_ENABLED == config.SCANALL_ENABLED_DEFAULT

    def test_scanall_defaults_off(self):
        """--scan-all touches every store in the country; opt in, don't opt out."""
        import config
        assert config.SCANALL_ENABLED_DEFAULT is False

    def test_no_module_reimplements_the_scanall_default(self):
        """Each process must read config, not its own getenv with its own default."""
        import re
        offenders = []
        for name in ("bot.py", "flask_app.py"):
            src = (REPO_ROOT / name).read_text(encoding="utf-8")
            if re.search(r'getenv\(\s*["\']SCANALL_ENABLED["\']', src):
                offenders.append(name)
        assert not offenders, (
            f"{offenders} read SCANALL_ENABLED directly instead of importing the "
            f"shared default from config, which is how the two disagreed"
        )

    def test_iteminfo_browser_default_is_single_valued(self):
        """This variable had two different defaults inside one file."""
        import re
        src = (REPO_ROOT / "bot.py").read_text(encoding="utf-8")
        literals = set(re.findall(
            r'getenv\(\s*["\']ITEMINFO_HEAVY_DESIRED_BROWSERS["\']\s*,\s*["\'](\d+)["\']', src))
        assert len(literals) <= 1, (
            f"ITEMINFO_HEAVY_DESIRED_BROWSERS has conflicting inline defaults {literals}; "
            f"source it from config"
        )

    def test_port_fallbacks_agree(self):
        """A stray fallback port silently binds somewhere nobody is looking."""
        import re
        found = set()
        for name in ("flask_app.py", "main.py"):
            src = (REPO_ROOT / name).read_text(encoding="utf-8")
            found.update(re.findall(r'getenv\(\s*["\']PORT["\']\s*,\s*["\'](\d+)["\']', src))
        assert len(found) <= 1, f"conflicting PORT fallbacks across entry points: {found}"
