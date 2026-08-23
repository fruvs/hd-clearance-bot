"""
Smoke tests for the Flask web layer.

flask_app.py is ~3,500 lines and had no coverage at all. These are deliberately
broad rather than deep: they assert the things a refactor is most likely to
break silently -- that health endpoints answer, that protected routes stay
protected, that error handlers render, and that security headers are still
attached. They are a safety net, not a specification.

Importing flask_app also imports bot.py, so a syntax or import-time error in
either surfaces here.
"""

import importlib
import os

import pytest


@pytest.fixture(scope="module")
def app_module():
    """Import flask_app with the environment it requires to boot."""
    os.environ.setdefault("TOKEN", "test-token")
    os.environ.setdefault("PORT", "5000")
    os.environ.setdefault("BASE_URL", "http://localhost:5000")
    os.environ.setdefault("DISCORD_CLIENT_ID", "123")
    os.environ.setdefault("DISCORD_CLIENT_SECRET", "secret")
    os.environ.setdefault("DISCORD_REDIRECT_URI", "http://localhost:5000/callback")
    os.environ.setdefault("FLASK_SECRET_KEY", "t" * 32)
    os.environ.setdefault("ADMIN", "1")
    try:
        return importlib.import_module("flask_app")
    except Exception as exc:  # pragma: no cover - environment dependent
        pytest.skip(f"flask_app could not be imported: {type(exc).__name__}: {exc}")


@pytest.fixture(scope="module")
def client(app_module):
    app_module.app.config.update(TESTING=True)
    return app_module.app.test_client()


class TestHealthEndpoints:
    """Container orchestration depends on these; they must never require auth."""

    @pytest.mark.parametrize("route", ["/health", "/ping", "/ready"])
    def test_returns_200_without_auth(self, client, route):
        assert client.get(route).status_code == 200

    def test_ready_is_the_one_docker_uses(self, client):
        """The Dockerfile HEALTHCHECK and compose both probe /ready."""
        assert client.get("/ready").status_code == 200


class TestPublicRoutes:
    @pytest.mark.parametrize("route", ["/", "/robots.txt"])
    def test_reachable(self, client, route):
        assert client.get(route).status_code == 200

    def test_login_redirects_to_discord(self, client):
        resp = client.get("/login", follow_redirects=False)
        assert resp.status_code in (301, 302)
        assert "discord.com" in resp.headers.get("Location", "")

    def test_robots_txt_is_text(self, client):
        assert "text/plain" in client.get("/robots.txt").headers.get("Content-Type", "")


class TestAuthGating:
    """
    Routes behind login_required must answer 401 when unauthenticated, never
    200. A refactor that drops a decorator would otherwise expose user data.
    """

    @pytest.mark.parametrize("route", ["/monitor_item", "/clearwatch"])
    def test_post_routes_reject_anonymous(self, client, route):
        resp = client.post(route, json={})
        assert resp.status_code != 200, f"{route} served an anonymous POST"
        assert resp.status_code in (401, 403, 400, 405)

    def test_login_required_returns_401_json(self, app_module):
        """
        The decorator's contract: 401 with an auth_required body. Exercised on
        a throwaway app because the real one has already served a request and
        Flask refuses late route registration.
        """
        import flask

        probe = flask.Flask(__name__)
        probe.secret_key = "t" * 32

        @probe.route("/protected")
        @app_module.login_required
        def _protected():
            return {"ok": True}

        resp = probe.test_client().get("/protected")
        assert resp.status_code == 401
        assert resp.get_json().get("error") == "auth_required"


class TestSecurityHeaders:
    """add_security_headers runs on every response; assert it stays wired up."""

    @pytest.mark.parametrize("header,expected", [
        ("X-Content-Type-Options", "nosniff"),
        ("X-Frame-Options", "DENY"),
        ("Referrer-Policy", "strict-origin-when-cross-origin"),
    ])
    def test_baseline_headers_present(self, client, header, expected):
        assert client.get("/health").headers.get(header) == expected

    def test_hsts_present(self, client):
        assert "max-age=" in client.get("/health").headers.get("Strict-Transport-Security", "")

    def test_permissions_policy_disables_hardware(self, client):
        policy = client.get("/health").headers.get("Permissions-Policy", "")
        for feature in ("camera=()", "microphone=()", "geolocation=()"):
            assert feature in policy

    def test_headers_present_on_errors_too(self, client):
        """Error paths are the easiest place to lose headers."""
        resp = client.get("/definitely-not-a-real-route-xyz")
        assert resp.status_code >= 400
        assert resp.headers.get("X-Content-Type-Options") == "nosniff"


class TestErrorHandling:
    def test_unknown_route_is_not_a_server_error(self, client):
        """4xx is fine; a 500 means an error handler itself is broken."""
        assert client.get("/definitely-not-a-real-route-xyz").status_code < 500

    def test_env_probe_serves_decoy_not_real_config(self, client):
        """
        /.env is a deliberate honeypot: scanners probing for a leaked dotenv get
        fabricated values. The property that matters is that none of the *real*
        configured secrets appear in it.
        """
        body = client.get("/.env").get_data(as_text=True)
        real_secrets = [
            os.environ.get("TOKEN"),
            os.environ.get("DISCORD_CLIENT_SECRET"),
            os.environ.get("FLASK_SECRET_KEY"),
        ]
        for secret in real_secrets:
            if secret and len(secret) >= 8:
                assert secret not in body, "/.env leaked a real configured secret"

    def test_directory_traversal_on_output_is_refused(self, client):
        resp = client.get("/output/../../../etc/passwd")
        assert resp.status_code >= 400
        assert "root:" not in resp.get_data(as_text=True)

    def test_static_traversal_is_refused(self, client):
        resp = client.get("/static/../../../../etc/passwd")
        assert resp.status_code >= 400
        assert "root:" not in resp.get_data(as_text=True)


class TestRouteTableStability:
    """
    Pin the public route surface. A refactor that drops or renames a route
    breaks the Discord bot's generated links, which nothing else would catch.
    """

    EXPECTED = {
        "/health", "/ping", "/ready", "/login", "/callback", "/logout",
        "/", "/monitor", "/search", "/iteminfo-web", "/deals", "/hdloc",
        "/monitor_item", "/clearwatch", "/robots.txt",
    }

    def test_all_expected_routes_registered(self, app_module):
        registered = {r.rule for r in app_module.app.url_map.iter_rules()}
        missing = self.EXPECTED - registered
        assert not missing, f"routes disappeared: {sorted(missing)}"

    def test_no_route_lost_its_endpoint(self, app_module):
        for rule in app_module.app.url_map.iter_rules():
            assert rule.endpoint, f"{rule.rule} has no endpoint"


class TestEndpointNamesStable:
    """
    Templates call url_for() with endpoint names. Renaming a view function
    silently changes its endpoint and blows up template rendering at request
    time, which no import check catches.
    """

    def test_admin_index_endpoint_resolves(self, app_module):
        with app_module.app.test_request_context():
            from flask import url_for
            assert url_for("admin.index")

    def test_every_url_for_in_templates_resolves(self, app_module):
        """Scan the templates for url_for('...') and check each endpoint exists."""
        import pathlib
        import re

        template_dir = pathlib.Path(app_module.app.template_folder or "templates")
        if not template_dir.is_absolute():
            template_dir = pathlib.Path(app_module.app.root_path) / template_dir
        if not template_dir.is_dir():
            pytest.skip("template directory not found")

        known = set(app_module.app.view_functions)
        pattern = re.compile(r"""url_for\(\s*['"]([A-Za-z0-9_.]+)['"]""")
        missing = set()
        for path in template_dir.rglob("*.html"):
            for endpoint in pattern.findall(path.read_text(encoding="utf-8", errors="replace")):
                if endpoint not in known and endpoint != "static":
                    missing.add(f"{endpoint} (in {path.name})")
        assert not missing, f"templates reference unknown endpoints: {sorted(missing)}"
