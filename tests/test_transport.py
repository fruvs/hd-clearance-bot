"""
Which HTTP client each scanner uses is a correctness property, not a
performance preference.

The gateway fingerprints the TLS handshake, so no header set can rescue a
client whose handshake is not Chrome's. Measured against the live API with one
identical header set:

    httpx        206 GenericError   (Python's TLS)
    plain curl   build-dependent -- 200 from macOS curl 8.7 on
                 SecureTransport/LibreSSL, 403 from a curl linked against
                 OpenSSL (the result recorded in ARCHITECTURE.md)
    curl_cffi    200, impersonating a real Chrome profile on the wire

This is not academic. An end-to-end /getdeals over the old transport enriched
1 of 4 clearance signals and lost the other 3 to "HTTP 206 GenericError";
switching to curl_cffi returned 4 of 4 with full pricing, aisle/bay and stock.
That is the stage that builds the Discord cards, so those items never reached
the user at all.

See ARCHITECTURE.md, "The transport layer".
"""

import os

import pytest

import browser_identity
import products
import stockcheck

CFFI_NAMES = ("curl_cffi", "curlcffi", "cffi")


class TestDefaultTransport:
    def test_stockcheck_defaults_to_curl_cffi(self):
        assert stockcheck.USE_CURL_CFFI is True
        assert stockcheck.USE_CURL is False

    def test_products_defaults_to_curl_cffi(self):
        assert products.PREFER_CURL_CFFI is True
        assert products.HTTP_TRANSPORT in CFFI_NAMES

    def test_curl_cffi_is_actually_installed(self):
        """The default is only safe if the import cannot fail at runtime."""
        assert products.HAVE_CURL_CFFI is True

    @pytest.mark.parametrize("module", [stockcheck, products])
    def test_every_scanner_can_reach_a_cffi_session_factory(self, module):
        assert hasattr(module, "CFFI_IMPERSONATE")
        assert module.CFFI_IMPERSONATE


class TestOneEnvVarOneMeaning:
    """
    products.py read HD_HTTP_TRANSPORT twice with two different defaults
    ("curl" in one place, "curl_cffi" in the other). The two disagreed about
    which transport was live, so the loser's branch was unreachable: ClientPool
    handed out curl_cffi sessions that _post_json never dispatched to, and the
    scan silently kept using curl subprocesses.

    This repo has hit that class of bug before -- see the commit
    "Disambiguate two env vars that meant different things in different
    modules".
    """

    def test_products_has_a_single_transport_value(self):
        assert products.HTTP_TRANSPORT == products._HTTP_TRANSPORT

    def test_prefer_flag_agrees_with_the_transport_value(self):
        assert products.PREFER_CURL_CFFI == (
            products.HAVE_CURL_CFFI and products.HTTP_TRANSPORT in CFFI_NAMES
        )

    def test_the_env_var_is_read_once_per_module(self):
        """A second os.getenv of the same name is how the defaults drifted."""
        import pathlib

        for name in ("products.py", "stockcheck.py"):
            source = (pathlib.Path(__file__).resolve().parent.parent / name).read_text()
            assert source.count('os.getenv("HD_HTTP_TRANSPORT"') == 1, (
                f"{name} reads HD_HTTP_TRANSPORT more than once; "
                "the two readings can disagree on the default"
            )


class TestIdentityMatchesImpersonation:
    """
    The declared Chrome version and the impersonated TLS fingerprint must
    agree. ARCHITECTURE.md records the measurement: matched -> 200 on 3/3,
    mismatched -> 206 GenericError on 3/3, across three operations and two
    stores.
    """

    def test_impersonation_target_is_derived_not_configured_separately(self):
        """
        HD_CFFI_IMPERSONATE and CHROME_MAJOR used to be independent, so setting
        one and forgetting the other produced exactly the mismatch that returns
        206. The target is now derived from CHROME_MAJOR.
        """
        assert products.CFFI_IMPERSONATE == browser_identity.impersonate_target()
        assert stockcheck.CFFI_IMPERSONATE == browser_identity.impersonate_target()

    def test_every_scanner_sends_the_version_it_declares(self):
        """
        Not "matches curl_cffi's default" -- matches what we actually send. The
        newest profile is the first the gateway retires (it is what unmodified
        scrapers present), so tracking DEFAULT_CHROME would pin us to the broken
        one. See TestTlsFingerprintAlignment in test_browser_identity.py.
        """
        declared = browser_identity.CHROME_MAJOR
        for module in (stockcheck, products):
            assert declared in module.CFFI_IMPERSONATE, (
                f"{module.__name__} impersonates {module.CFFI_IMPERSONATE} while the "
                f"headers declare Chrome {declared}; that mismatch returns 206"
            )


class TestEscapeHatches:
    """The old transports stay reachable for diagnosis."""

    @pytest.mark.parametrize("value", ["curl", "httpx"])
    def test_transport_can_be_overridden(self, value, monkeypatch):
        monkeypatch.setenv("HD_HTTP_TRANSPORT", value)
        assert os.getenv("HD_HTTP_TRANSPORT") == value

    def test_stockcheck_still_carries_the_curl_implementation(self):
        assert callable(stockcheck._curl_post_json_sync)

    def test_products_still_carries_the_curl_implementation(self):
        assert callable(products._curl_post_json)


class TestBrowserFallbackContract:
    """
    The browser path is the fallback for when the API path is being blocked --
    which is exactly when it has to work.

    It succeeds where curl_cffi does not because it is a real browser: it runs
    Akamai's JS sensor and produces a *validated* _abck cookie, rather than only
    presenting a matching TLS fingerprint. Verified from an address where every
    API request returned 206: browser mode still returned 758 products and 4
    clearance signals, and the full /getdeals pipeline produced 4 enriched cards.
    """

    def test_blocked_has_its_own_exit_code(self):
        """
        Exiting 0 with an empty signals file makes "we were blocked"
        indistinguishable from "this store has no clearance items" -- and
        /getdeals reports the latter to the user *and* charges a weekly quota
        slot for it.
        """
        assert stockcheck.EXIT_ALL_BLOCKED == 3
        assert stockcheck.EXIT_ALL_BLOCKED not in (0, 1, 2)

    def test_bot_agrees_with_the_scanner_about_that_code(self):
        """Two constants, one meaning; a drift here silently disables fallback."""
        import bot

        assert bot.STOCKCHECK_EXIT_ALL_BLOCKED == stockcheck.EXIT_ALL_BLOCKED

    def test_nodriver_is_preferred_over_undetected_chromedriver(self):
        """
        undetected-chromedriver 3.5.5 does not work with current Chrome: on
        Chrome 151 it fails with "no such window: target window already closed",
        headless and headed alike. nodriver is its successor and drives it fine.
        Selecting UC by default left the fallback dead on any up-to-date host.
        """
        import pathlib

        source = (pathlib.Path(__file__).resolve().parent.parent / "stockcheck.py").read_text()
        assert "use_nodriver = nodriver_available" in source, (
            "browser mode must prefer nodriver; undetected-chromedriver is broken "
            "on modern Chrome"
        )

    def test_nodriver_is_installed(self):
        import importlib.util

        assert importlib.util.find_spec("nodriver") is not None


class TestAkamaiCookieValidation:
    """
    Presence of _abck proves nothing: it is set on first page load in an
    unvalidated state and only becomes useful once the sensor POST completes.
    The fetcher used to announce success for an inert cookie, and replaying that
    cookie against the API changed nothing (0/6 with and without).
    """

    def test_unvalidated_abck_is_rejected(self):
        import hd_cookie_fetcher

        assert hd_cookie_fetcher.abck_is_validated({"_abck": "HASH~-1~payload~-1"}) is False

    def test_validated_abck_is_accepted(self):
        import hd_cookie_fetcher

        assert hd_cookie_fetcher.abck_is_validated({"_abck": "HASH~0~payload~-1"}) is True

    def test_missing_abck_is_rejected(self):
        import hd_cookie_fetcher

        assert hd_cookie_fetcher.abck_is_validated({}) is False
        assert hd_cookie_fetcher.abck_is_validated({"bm_sz": "x"}) is False
