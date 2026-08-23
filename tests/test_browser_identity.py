"""
Tests for browser-identity consistency.

Six different Chrome versions were hardcoded across the API layer (120, 131,
134, 141, 143, 144) alongside three different ``sec-ch-ua`` brand versions. The
gateway's bot management cross-checks the User-Agent against the client hints
against the TLS fingerprint, so a request claiming three different versions is
self-inconsistent in a way a real browser never is.
"""

import re

import pytest

import browser_identity
import hd_headers
import itemsearchworking as isw

UA_CHROME = re.compile(r"Chrome/(\d+)")
HINT_CHROME = re.compile(r'"Google Chrome";v="(\d+)"')


def _ua_version(ua: str) -> str:
    m = UA_CHROME.search(ua)
    assert m, f"no Chrome version in User-Agent: {ua!r}"
    return m.group(1)


def _hint_version(hint: str) -> str:
    m = HINT_CHROME.search(hint)
    assert m, f"no Chrome version in sec-ch-ua: {hint!r}"
    return m.group(1)


class TestIdentityInternallyConsistent:
    def test_ua_matches_client_hint(self):
        hints = browser_identity.client_hint_headers()
        assert _ua_version(browser_identity.DESKTOP_USER_AGENT) == _hint_version(hints["sec-ch-ua"])

    def test_ua_platform_matches_hint_platform(self):
        """A macOS UA with a Windows client hint is an instant tell."""
        hints = browser_identity.client_hint_headers()
        ua_is_mac = "Macintosh" in browser_identity.DESKTOP_USER_AGENT
        hint_is_mac = "macOS" in hints["sec-ch-ua-platform"]
        assert ua_is_mac == hint_is_mac

    def test_chrome_major_is_an_int(self):
        assert browser_identity.chrome_major_int() > 0

    def test_desktop_ua_is_not_mobile(self):
        assert "iPhone" not in browser_identity.DESKTOP_USER_AGENT
        assert browser_identity.client_hint_headers()["sec-ch-ua-mobile"] == "?0"


class TestConsumersAgree:
    """Every module that builds headers must present the same version."""

    def test_hd_headers_desktop_ua_matches_canonical(self):
        assert hd_headers.DEFAULT_DESKTOP_UA == browser_identity.DESKTOP_USER_AGENT

    def test_itemsearchworking_ua_matches_canonical(self):
        assert isw.DEFAULT_USER_AGENT == browser_identity.DESKTOP_USER_AGENT

    def test_hd_headers_built_headers_are_self_consistent(self):
        h = hd_headers.build_desktop_headers()
        assert _ua_version(h["user-agent"]) == _hint_version(h["sec-ch-ua"])

    def test_itemsearchworking_built_headers_are_self_consistent(self):
        h = isw.build_headers("b2b-pip-desktop", isw.DEFAULT_USER_AGENT)
        assert _ua_version(h["user-agent"]) == _hint_version(h["sec-ch-ua"])

    def test_both_modules_agree_with_each_other(self):
        a = hd_headers.build_desktop_headers()
        b = isw.build_headers("b2b-pip-desktop", isw.DEFAULT_USER_AGENT)
        assert _ua_version(a["user-agent"]) == _ua_version(b["user-agent"])
        assert _hint_version(a["sec-ch-ua"]) == _hint_version(b["sec-ch-ua"])


class TestTlsFingerprintAlignment:
    """
    The declared version and the TLS fingerprint must agree.

    This used to assert CHROME_MAJOR == curl_cffi's DEFAULT_CHROME, which was a
    stand-in for the real rule and is now known to be wrong. The gateway retires
    fingerprints, and the newest profile is retired first because it is what
    every unmodified scraper presents: measured 2026-08-20, chrome146 (then
    DEFAULT_CHROME) went from serving hundreds of successful requests to
    returning 206 on all of them, while chrome131 returned 200 from the same
    address. Pinning to DEFAULT_CHROME would force the broken configuration.

    What has to hold is that the version we *declare* matches the profile we
    actually *send* -- whatever version that is.
    """

    def test_declared_version_matches_the_profile_we_send(self):
        target = browser_identity.impersonate_target()
        m = re.search(r"(\d+)", target)
        if not m:
            # "chrome" is curl_cffi's alias for its newest build; resolve it.
            impersonate = pytest.importorskip("curl_cffi.requests.impersonate")
            default = getattr(impersonate, "DEFAULT_CHROME", "")
            m = re.search(r"(\d+)", str(default))
            if not m:
                pytest.skip(f"cannot resolve impersonation target {target!r}")
        assert browser_identity.chrome_major_int() == int(m.group(1)), (
            f"headers claim Chrome {browser_identity.chrome_major_int()} but we "
            f"impersonate {target}; the TLS fingerprint and the UA disagree, which "
            "returns 206 GenericError on every request"
        )

    def test_the_target_is_one_curl_cffi_actually_has(self):
        """
        A profile name curl_cffi does not implement silently falls back to its
        default, which reintroduces the mismatch from the other direction.
        """
        available = browser_identity.available_chrome_majors()
        if not available:
            pytest.skip("cannot enumerate curl_cffi profiles")
        assert browser_identity.chrome_major_int() in available, (
            f"CHROME_MAJOR={browser_identity.CHROME_MAJOR} has no curl_cffi profile; "
            f"available: {available}"
        )

    def test_one_knob_moves_ua_hints_and_tls_together(self):
        """
        The UA, the client hints and the impersonation target must all follow
        CHROME_MAJOR. Two independent env vars is how they drift apart.
        """
        major = browser_identity.chrome_major_int()
        assert f"Chrome/{major}." in browser_identity.DESKTOP_USER_AGENT
        assert f'v="{major}"' in browser_identity.SEC_CH_UA
        assert str(major) in browser_identity.impersonate_target()


class TestNoHardcodedVersionsRemain:
    """
    Every declared Chrome version must come from browser_identity. A hardcoded
    one is not a style issue here: a version that disagrees with the TLS
    fingerprint on the wire returns 206 GenericError on every request, measured
    at 0/7 success versus 7/7 when matched.
    """

    import pathlib as _pathlib
    REPO = _pathlib.Path(__file__).resolve().parent.parent

    def test_no_hardcoded_chrome_version_in_source(self):
        import re
        offenders = []
        for path in sorted(self.REPO.glob("*.py")):
            if path.name == "browser_identity.py":
                continue  # the one legitimate home for a version literal
            for i, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if re.search(r"Chrome/\d+", line):
                    offenders.append(f"{path.name}:{i}")
        assert not offenders, (
            f"hardcoded Chrome versions found at {offenders}; source them from "
            f"browser_identity so the UA cannot drift from the TLS fingerprint"
        )

    def test_no_hardcoded_sec_ch_ua_brand_version(self):
        import re
        offenders = []
        for path in sorted(self.REPO.glob("*.py")):
            if path.name == "browser_identity.py":
                continue
            for i, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if re.search(r'"(?:Google )?Chrom(?:e|ium)";v="\d+"', line):
                    offenders.append(f"{path.name}:{i}")
        assert not offenders, f"hardcoded sec-ch-ua brand versions at {offenders}"


class TestRealBrowserIdentity:
    """
    Launched browsers need the opposite treatment to curl_cffi requests: they
    generate their own TLS handshake, so their UA must match the binary that is
    running -- or be left alone entirely.
    """

    def test_local_chrome_helpers_agree(self):
        import browser_identity as bi
        major, ua = bi.local_chrome_major(), bi.local_chrome_user_agent()
        if major is None:
            assert ua is None, "no detected browser must mean no override"
        else:
            assert ua and f"Chrome/{major}." in ua

    def test_no_override_is_signalled_by_none(self):
        """None must mean 'omit the flag', never 'use a hardcoded default'."""
        import browser_identity as bi
        assert bi.local_chrome_user_agent() is None or isinstance(bi.local_chrome_user_agent(), str)

    def test_browser_paths_do_not_pin_a_literal_ua(self):
        """The launch sites must go through the helper, not a string literal."""
        import pathlib
        repo = pathlib.Path(__file__).resolve().parent.parent
        for name in ("hd_cookie_fetcher.py", "hd_browser_api.py", "stockcheck.py"):
            src = (repo / name).read_text(encoding="utf-8")
            if "--user-agent=" in src or "user_agent" in src:
                assert "local_chrome_user_agent" in src, (
                    f"{name} sets a browser User-Agent without using "
                    f"browser_identity.local_chrome_user_agent()"
                )
