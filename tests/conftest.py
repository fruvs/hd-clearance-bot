"""Shared test fixtures.

The JSON files in ``tests/fixtures/`` are real Home Depot GraphQL responses
captured from the live gateway. They are the contract: if Home Depot changes a
response shape, these tests fail rather than the scanner silently writing empty
records.
"""

import json
import os
import pathlib
import sys

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
FIXTURE_DIR = pathlib.Path(__file__).resolve().parent / "fixtures"

# Modules under test live at the repo root.
sys.path.insert(0, str(REPO_ROOT))

# config.py raises ValueError at import time when TOKEN/PORT/BASE_URL are unset,
# and nearly every module imports it -- so without this, most of the codebase is
# simply not importable under test. Set placeholders before any test collects.
# These are obvious non-secrets; nothing here reaches the network.
os.environ.setdefault("TOKEN", "test-token-not-real")
os.environ.setdefault("PORT", "5000")
os.environ.setdefault("BASE_URL", "http://localhost:5000")
os.environ.setdefault("DISCORD_CLIENT_ID", "000000000000000000")
os.environ.setdefault("DISCORD_CLIENT_SECRET", "test-client-secret-not-real")

# flask_app reads its security settings once, at import. Whichever test file
# imports it first therefore decides them for the whole session -- and the files
# disagreed, so the suite passed file-by-file and failed as a whole: every test
# client shares one address, so the per-IP guards saw the suite itself as an
# attacker and returned 429s and 403s to tests asserting on real responses.
#
# Fixed here rather than per-file because "before any import" is the only place
# the setting is deterministic. No test exercises these guards; the ones that
# would want them on can set them and reload.
os.environ.setdefault("SECURITY_ENABLE_IP_GUARD", "0")
os.environ.setdefault("SECURITY_ENABLE_UA_GUARD", "0")

# Same problem, same cause: ADMIN is read once at import, and the test files
# disagreed about who the admin is. Whichever imported flask_app first decided
# it, so the admin API tests were authenticated as nobody and got 403s that had
# nothing to do with what they were asserting. Fixed to one value here; the
# admin tests read it back rather than hard-coding their own.
os.environ.setdefault("ADMIN", "999")
os.environ.setdefault("DISCORD_REDIRECT_URI", "http://localhost:5000/callback")
os.environ.setdefault("FLASK_SECRET_KEY", "t" * 32)
os.environ.setdefault("ADMIN", "000000000000000000")
# Keep test runs from writing into the developer's real log files.
os.environ.setdefault("LOG_TO_CONSOLE", "0")


def load_fixture(name: str) -> dict:
    """Load a captured response by stem, e.g. ``load_fixture("search_model")``."""
    return json.loads((FIXTURE_DIR / f"{name}.json").read_text(encoding="utf-8"))


def fixture_text(name: str) -> str:
    """Raw JSON text of a fixture, for parsers that take a body string."""
    return (FIXTURE_DIR / f"{name}.json").read_text(encoding="utf-8")


@pytest.fixture(scope="session")
def product_response() -> str:
    return fixture_text("product_client_only_product")


@pytest.fixture(scope="session")
def mpi_response() -> str:
    return fixture_text("media_price_inventory")


@pytest.fixture(scope="session")
def search_response() -> str:
    return fixture_text("search_model")


@pytest.fixture(scope="session")
def aislebay_response() -> str:
    return fixture_text("aislebay_data")


@pytest.fixture(autouse=True)
def _reset_web_rate_limiter():
    """
    Give every test a clean rate-limit ledger.

    flask_app's per-IP limiter keeps its counters in module-level state, which
    is correct for a running server and wrong for a test session: every test
    client request arrives from the same address, so they accumulate against
    one budget and whichever tests happen to run late get 429s instead of the
    response they asserted on.

    That made the suite pass file-by-file and fail as a whole -- 28 failures
    that had nothing to do with the code under test, which is the kind of noise
    that teaches people to stop trusting the suite.
    """
    try:
        import flask_app
    except Exception:
        yield
        return

    def clear():
        for name in ("_ip_requests_10s", "_ip_requests_60s",
                     "_ip_temp_blocked_until", "_ip_bad_events"):
            state = getattr(flask_app, name, None)
            if hasattr(state, "clear"):
                state.clear()

    clear()
    yield
    clear()
