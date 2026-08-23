"""
Tests for secret redaction in debug output.

``--debug`` dumps raw curl traces, request headers and response bodies. Those
carry Akamai session cookies, the customer token and proxy credentials. This
repo is public and its logs get pasted into issues, so redaction failing open
is a credential disclosure, not a cosmetic bug.
"""

import itemsearchworking as isw

COOKIE_VALUE = "_abck=SUPERSECRETABCKVALUE~-1~xyz; bm_sz=SECRETBMSZ; thda.s=SECRETSESSION"
TOKEN_VALUE = "eyJhbGciOiJIUzI1NiJ9.SECRETTOKENPAYLOAD.SECRETSIG"


class TestHeaderRedaction:
    def test_cookie_header_value_removed(self):
        out = isw._redact_text_for_log(f"Cookie: {COOKIE_VALUE}", True)
        assert "SUPERSECRETABCKVALUE" not in out
        assert "SECRETBMSZ" not in out

    def test_set_cookie_keeps_name_drops_value(self):
        """Knowing which cookie was set is useful; its value never is."""
        out = isw._redact_text_for_log("Set-Cookie: _abck=SUPERSECRETABCKVALUE; Path=/", True)
        assert "SUPERSECRETABCKVALUE" not in out
        assert "_abck" in out

    def test_customer_token_removed(self):
        out = isw._redact_text_for_log(f"X-Thd-Customer-Token: {TOKEN_VALUE}", True)
        assert "SECRETTOKENPAYLOAD" not in out

    def test_json_style_cookie_removed(self):
        out = isw._redact_text_for_log(f'{{"Cookie": "{COOKIE_VALUE}"}}', True)
        assert "SUPERSECRETABCKVALUE" not in out

    def test_x_api_cookies_removed(self):
        out = isw._redact_text_for_log("x-api-cookies: {\"x-user-id\":\"SECRETUSERID\"}", True)
        assert "SECRETUSERID" not in out

    def test_curl_dash_h_cookie_removed(self):
        out = isw._redact_text_for_log(f"curl -H cookie: {COOKIE_VALUE} -H accept: */*", True)
        assert "SUPERSECRETABCKVALUE" not in out

    def test_proxy_credentials_removed(self):
        out = isw._redact_text_for_log(
            "curl --proxy http://user123:pass456@proxy.example.com:8080 https://x", True
        )
        assert "pass456" not in out

    def test_every_pattern_applies_not_just_the_first(self):
        """
        The redaction loop builds a closure per pattern. If those closures
        captured the loop variable late, only the final pattern's group indices
        would be used. Exercise all of them in one blob.
        """
        blob = "\n".join([
            f"Cookie: {COOKIE_VALUE}",
            "Set-Cookie: bm_sv=SECRETBMSV; Path=/",
            f"X-Thd-Customer-Token: {TOKEN_VALUE}",
            'x-api-cookies: {"x-user-id":"SECRETUSERID"}',
            f'{{"Cookie": "{COOKIE_VALUE}"}}',
        ])
        out = isw._redact_text_for_log(blob, True)
        for secret in ("SUPERSECRETABCKVALUE", "SECRETBMSZ", "SECRETBMSV",
                       "SECRETTOKENPAYLOAD", "SECRETUSERID", "SECRETSESSION"):
            assert secret not in out, f"{secret} survived redaction"

    def test_multiline_trace_redacted_on_every_line(self):
        blob = "\n".join(f"Cookie: _abck=SECRETNUMBER{i}" for i in range(5))
        out = isw._redact_text_for_log(blob, True)
        for i in range(5):
            assert f"SECRETNUMBER{i}" not in out

    def test_disabled_flag_passes_text_through(self):
        """redact=False is the documented opt-out; it must not silently redact."""
        assert "SUPERSECRETABCKVALUE" in isw._redact_text_for_log(f"Cookie: {COOKIE_VALUE}", False)

    def test_non_sensitive_content_survives(self):
        text = "GET /p/306307816 HTTP/2\naccept: */*\nuser-agent: Mozilla/5.0"
        out = isw._redact_text_for_log(text, True)
        assert "306307816" in out and "Mozilla/5.0" in out


class TestHeaderDictRedaction:
    def test_cookie_header_masked(self):
        out = isw._redact_headers_for_log({"cookie": COOKIE_VALUE, "accept": "*/*"}, True)
        assert "SUPERSECRETABCKVALUE" not in str(out)
        assert out["accept"] == "*/*"

    def test_token_header_masked(self):
        out = isw._redact_headers_for_log({"x-thd-customer-token": TOKEN_VALUE}, True)
        assert "SECRETTOKENPAYLOAD" not in str(out)

    def test_disabled_flag_passes_through(self):
        out = isw._redact_headers_for_log({"cookie": COOKIE_VALUE}, False)
        assert "SUPERSECRETABCKVALUE" in str(out)


class TestValueMasking:
    def test_mask_keeps_only_a_short_prefix(self):
        masked = isw._mask_value("SUPERSECRETVALUE1234567890", keep=6)
        assert "SECRETVALUE" not in masked
        assert len(masked) < len("SUPERSECRETVALUE1234567890") + 20

    def test_mask_handles_short_values(self):
        isw._mask_value("ab", keep=6)  # must not raise


class TestRedactionIsTheDefault:
    """
    The masking above was correct, and unreachable.

    ``--redact-secrets`` was ``store_true`` and not one of the eighteen call
    sites in ``bot.py`` passed it, so every ``--debug`` trace the bot produced
    carried live Akamai cookies. ``stockcheck.DEBUG_LOG_SENSITIVE`` defaulted to
    ``"1"``, printing the same headers verbatim into ``api_debug.log``. A
    redactor nobody switches on is a redactor that does not exist, so the
    default is the part worth pinning.
    """

    def test_itemsearch_redacts_unless_told_otherwise(self):
        import ast
        import pathlib

        src = pathlib.Path(isw.__file__).read_text(encoding="utf-8")
        for node in ast.walk(ast.parse(src)):
            if not (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "add_argument"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and node.args[0].value == "--redact-secrets"
            ):
                continue
            default = next((kw.value for kw in node.keywords if kw.arg == "default"), None)
            assert isinstance(default, ast.Constant) and default.value is True, (
                "--redact-secrets must default to on; a debug trace is pasted into "
                "issues and carries session cookies"
            )
            return
        raise AssertionError("--redact-secrets is no longer declared in itemsearchworking")

    def test_stockcheck_masks_unless_told_otherwise(self):
        import pathlib
        import re

        import stockcheck

        src = pathlib.Path(stockcheck.__file__).read_text(encoding="utf-8")
        match = re.search(
            r'DEBUG_LOG_SENSITIVE\s*=\s*os\.getenv\(\s*"DEBUG_LOG_SENSITIVE"\s*,\s*"(\d)"\s*\)',
            src,
        )
        assert match, "DEBUG_LOG_SENSITIVE is no longer read from the environment"
        assert match.group(1) == "0", "DEBUG_LOG_SENSITIVE must default off; 1 logs cookies verbatim"
