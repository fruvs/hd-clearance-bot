"""
Tests for the admin API surface.

The admin blueprint is the most privileged thing the web layer exposes and had
no coverage. Two properties matter:

* every one of its auth layers still bites (session, XHR-only, CSRF, one-shot
  nonce) -- these are cheap to break silently during a refactor
* no endpoint answers a malformed request with a 500

The second is not hypothetical: `/admin/broadcast` indexed `request.json`
directly, so a body missing "scope" was an unhandled KeyError, and an unknown
guild id was an AttributeError on `None.members`.
"""

import importlib
import os

import pytest

CSRF = "test-csrf-token"
# Taken from the environment conftest fixes, so this cannot drift out of
# step with whatever flask_app was imported with.
ADMIN_ID = os.environ.get("ADMIN", "999")


@pytest.fixture(scope="module")
def app_module():
    for key, value in {
        "TOKEN": "test-token",
        "PORT": "5000",
        "BASE_URL": "http://localhost:5000",
        "DISCORD_CLIENT_ID": "123",
        "DISCORD_CLIENT_SECRET": "secret",
        "DISCORD_REDIRECT_URI": "http://localhost:5000/callback",
        "FLASK_SECRET_KEY": "t" * 32,
        "ADMIN": ADMIN_ID,
        "LOG_TO_CONSOLE": "0",
        # The IP guard is exercised elsewhere; here it would just rate-limit
        # the suite itself, since every test shares one client address.
        "SECURITY_ENABLE_IP_GUARD": "0",
        "SECURITY_ENABLE_UA_GUARD": "0",
    }.items():
        os.environ[key] = value
    try:
        return importlib.import_module("flask_app")
    except Exception as exc:  # pragma: no cover - environment dependent
        pytest.skip(f"flask_app could not be imported: {type(exc).__name__}: {exc}")


@pytest.fixture
def client(app_module):
    app_module.app.config.update(TESTING=True)
    c = app_module.app.test_client()
    with c.session_transaction() as sess:
        sess["user"] = {"id": ADMIN_ID, "username": "admin-test"}
        sess["guilds"] = []
        sess["guild_roles"] = {}
        sess["_csrf_token"] = CSRF
    return c


def _headers(**extra):
    headers = {"X-Requested-With": "XMLHttpRequest", "X-CSRF-Token": CSRF}
    headers.update(extra)
    return headers


def _nonce(client):
    response = client.post("/admin/nonce", headers=_headers())
    assert response.status_code == 200, "could not obtain an admin nonce"
    return response.get_json()["nonce"]


def _authed(client, method, path, **kwargs):
    headers = _headers(**{"X-Admin-Nonce": _nonce(client)})
    headers.update(kwargs.pop("headers", {}))
    return client.open(path, method=method, headers=headers, **kwargs)


class TestAuthLayers:
    """Each layer is independently load-bearing."""

    def test_anonymous_is_rejected(self, app_module):
        app_module.app.config.update(TESTING=True)
        anon = app_module.app.test_client()
        assert anon.get("/admin/summary").status_code in (401, 403, 404)

    def test_non_xhr_request_is_not_acknowledged(self, client):
        """Admin APIs are same-origin XHR only; a browser hit gets a 404."""
        response = client.get("/admin/summary", headers={"X-CSRF-Token": CSRF})
        assert response.status_code == 404

    def test_wrong_csrf_token_is_rejected(self, client):
        response = client.get(
            "/admin/summary",
            headers=_headers(**{"X-CSRF-Token": "wrong", "X-Admin-Nonce": _nonce(client)}),
        )
        assert response.status_code == 403

    def test_missing_nonce_is_rejected(self, client):
        assert client.get("/admin/summary", headers=_headers()).status_code == 403

    def test_a_nonce_cannot_be_replayed(self, client):
        nonce = _nonce(client)
        first = client.get("/admin/summary", headers=_headers(**{"X-Admin-Nonce": nonce}))
        second = client.get("/admin/summary", headers=_headers(**{"X-Admin-Nonce": nonce}))
        assert first.status_code == 200
        assert second.status_code == 403

    def test_the_admin_shell_itself_is_browser_navigable(self, client):
        """Only the shell; it is what loads the JS that calls the APIs."""
        assert client.get("/admin/").status_code == 200


class TestReadEndpointsAnswer:
    """These touch SQLite and the scheduler; none may 500."""

    @pytest.mark.parametrize(
        "path",
        [
            "/admin/summary",
            "/admin/activity",
            "/admin/watchlist",
            "/admin/alerts",
            "/admin/logs",
            "/admin/ip-blocklist",
            "/admin/settings",
        ],
    )
    def test_returns_ok(self, client, path):
        assert _authed(client, "GET", path).status_code == 200

    def test_summary_reports_the_fields_the_dashboard_reads(self, client):
        body = _authed(client, "GET", "/admin/summary").get_json()
        for field in (
            "total_watch_entries",
            "active_watch_users",
            "activity_24h",
            "scan_jobs_inflight",
        ):
            assert field in body


class TestBroadcastValidation:
    """
    Every one of these was a 500 before: the handler did
    `scope, msg = d["scope"], d["message"]` and then `.members` on a possibly
    None guild.
    """

    @pytest.mark.parametrize(
        "payload",
        [
            {},
            {"message": "hi"},
            {"scope": "everyone", "message": "hi"},
        ],
    )
    def test_bad_scope_is_a_400(self, client, payload):
        response = _authed(client, "POST", "/admin/broadcast", json=payload)
        assert response.status_code == 400

    @pytest.mark.parametrize("message", ["", "   "])
    def test_empty_message_is_a_400(self, client, message):
        response = _authed(client, "POST", "/admin/broadcast", json={"scope": "all", "message": message})
        assert response.status_code == 400

    def test_over_length_message_is_a_400(self, client):
        """Discord caps a message at 2000 chars; reject before we call it."""
        response = _authed(
            client, "POST", "/admin/broadcast", json={"scope": "all", "message": "x" * 2001}
        )
        assert response.status_code == 400

    def test_non_numeric_guild_is_a_400(self, client):
        response = _authed(
            client, "POST", "/admin/broadcast",
            json={"scope": "guild", "guild": "not-an-id", "message": "hi"},
        )
        assert response.status_code == 400

    def test_unknown_guild_is_a_404(self, client):
        response = _authed(
            client, "POST", "/admin/broadcast",
            json={"scope": "guild", "guild": "12345", "message": "hi"},
        )
        assert response.status_code == 404

    def test_no_broadcast_path_returns_500(self, client):
        """The property that actually matters, across every shape above."""
        for payload in (
            {},
            {"scope": "all"},
            {"scope": "guild", "message": "hi"},
            {"scope": "guild", "guild": "abc", "message": "hi"},
            {"scope": None, "message": None},
        ):
            response = _authed(client, "POST", "/admin/broadcast", json=payload)
            assert response.status_code < 500, f"{payload} produced {response.status_code}"


class TestBotLoopGuard:
    def test_loop_helper_tolerates_a_bot_that_has_not_started(self, app_module):
        """
        discord.py 2.x parks a _LoopSentinel on `bot.loop` until the client
        starts, and that sentinel raises AttributeError on any attribute
        access -- so `getattr(bot, "loop", None)` returns a truthy object that
        explodes on use. Requests arriving during startup 500'd on it.
        """
        assert app_module._bot_event_loop() is None

    def test_broadcast_reports_503_rather_than_500_when_not_running(self, client):
        response = _authed(
            client, "POST", "/admin/broadcast", json={"scope": "all", "message": "hello"}
        )
        assert response.status_code == 503


class TestForwardedIpTrust:
    """
    CF-Connecting-IP and X-Forwarded-For are request headers, so anything that
    can reach the port can set them. docker-compose publishes the port
    directly, so a client that bypasses the CDN could put a fresh address in
    that header on every request and walk through both the rate limiter and the
    IP blocklist -- or pin it to someone else's address to get them blocked.

    The default stays permissive on purpose: enabling this blind, behind a real
    proxy, would collapse every visitor onto the edge's own address and
    rate-limit the whole site at once. So the guard is opt-in via
    TRUSTED_PROXY_CIDRS, and start-up warns when it is unset.
    """

    def test_permissive_by_default(self, app_module):
        """Unset means the header is honoured -- the pre-existing behaviour."""
        assert app_module.TRUSTED_PROXY_NETWORKS == []
        with app_module.app.test_request_context(
            "/",
            environ_base={"REMOTE_ADDR": "203.0.113.5"},
            headers={"CF-Connecting-IP": "198.51.100.7"},
        ):
            assert app_module._get_client_ip() == "198.51.100.7"

    def test_untrusted_peer_cannot_claim_another_address(self, app_module, monkeypatch):
        monkeypatch.setattr(
            app_module, "TRUSTED_PROXY_NETWORKS",
            app_module._parse_trusted_proxies("173.245.48.0/20"),
        )
        with app_module.app.test_request_context(
            "/",
            environ_base={"REMOTE_ADDR": "203.0.113.5"},
            headers={"CF-Connecting-IP": "198.51.100.7"},
        ):
            assert app_module._get_client_ip() == "203.0.113.5"

    def test_trusted_peer_is_still_believed(self, app_module, monkeypatch):
        monkeypatch.setattr(
            app_module, "TRUSTED_PROXY_NETWORKS",
            app_module._parse_trusted_proxies("173.245.48.0/20"),
        )
        with app_module.app.test_request_context(
            "/",
            environ_base={"REMOTE_ADDR": "173.245.48.9"},
            headers={"CF-Connecting-IP": "198.51.100.7"},
        ):
            assert app_module._get_client_ip() == "198.51.100.7"

    def test_malformed_entries_do_not_discard_the_rest(self, app_module):
        parsed = app_module._parse_trusted_proxies("not-a-cidr,173.245.48.0/20")
        assert len(parsed) == 1

    def test_empty_configuration_parses_to_nothing(self, app_module):
        assert app_module._parse_trusted_proxies("") == []
        assert app_module._parse_trusted_proxies("  ,  ") == []
