#!/usr/bin/env python3
"""
Single source of truth for the browser identity we present.

Six different Chrome versions were hardcoded across the API layer (120, 131,
134, 141, 143 and 144) alongside three different ``sec-ch-ua`` brand versions.
That matters more here than ordinary duplication would: the gateway's bot
management cross-checks the ``User-Agent`` string against the ``sec-ch-ua``
client hints against the TLS fingerprint. A request claiming Chrome 120 in its
UA, Chrome 143 in its client hints, and presenting Chrome 146's TLS handshake is
self-inconsistent in a way a real browser never is.

Keep ``CHROME_MAJOR`` aligned with whatever ``curl_cffi`` actually impersonates
(``curl_cffi.requests.impersonate.DEFAULT_CHROME``), because that is what
determines the TLS fingerprint on the wire. When you bump curl_cffi, bump this.

**This is the highest-consequence constant in the repo.** Measured cookieless
from a single IP: declaring 146 against curl_cffi's chrome146 TLS returned 200
on 3/3 attempts; declaring 144, 120, or a UA/hint pair that disagreed with each
other returned ``206 GenericError`` on 3/3, across three different GraphQL
operations and two stores. The long-standing "206 GenericError" problem was
this mismatch -- not rate limiting, not IP reputation, not stale cookies.
Getting this wrong does not slow the API down, it takes it to zero.

Every value is env-overridable so the identity can be rotated without a code
change:

    CHROME_MAJOR=147 python main.py
"""

from __future__ import annotations

import os

# The Chrome version we present, in the UA, the client hints, and the TLS
# handshake alike. `impersonate_target()` derives the curl_cffi profile from
# this, so this one number moves all three together -- they must agree, and two
# independent settings is how they drift apart.
#
# Default tracks curl_cffi's DEFAULT_CHROME, because a profile curl_cffi
# maintains well is the one most likely to match a real browser exactly.
#
# **Treat it as an operational knob rather than a constant.** Which identities
# the gateway accepts moves, and it interacts with the source IP's reputation:
# measured 2026-08-20, chrome146 worked, then only chrome131 worked, then only
# chrome120, then none -- over about three hours of heavy testing from one
# address. Do not read a specific version out of that; read that when everything
# starts returning 206, the identity is worth sweeping before you conclude the
# proxies are dead. `python check_identity.py` does that in a minute.
CHROME_MAJOR = os.getenv("CHROME_MAJOR", "146")

# Platform strings. The UA and the client hint must agree.
PLATFORM_UA = os.getenv("CHROME_PLATFORM_UA", "Macintosh; Intel Mac OS X 10_15_7")
PLATFORM_HINT = os.getenv("CHROME_PLATFORM_HINT", "macOS")

DESKTOP_USER_AGENT = os.getenv(
    "HD_USER_AGENT",
    f"Mozilla/5.0 ({PLATFORM_UA}) AppleWebKit/537.36 (KHTML, like Gecko) "
    f"Chrome/{CHROME_MAJOR}.0.0.0 Safari/537.36",
)

# Home Depot's iOS app identity, used by the mobile-style header builder.
MOBILE_USER_AGENT = os.getenv(
    "HD_MOBILE_USER_AGENT",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 "
    "THDConsumer/7.58.0.15 (iPhone;iOS 17.4)",
)

SEC_CH_UA = os.getenv(
    "CHROME_SEC_CH_UA",
    f'"Google Chrome";v="{CHROME_MAJOR}", "Chromium";v="{CHROME_MAJOR}", '
    f'"Not A(Brand";v="24"',
)


def chrome_major_int() -> int:
    """``CHROME_MAJOR`` as an int, for callers that pin a driver version."""
    try:
        return int(str(CHROME_MAJOR).split(".", 1)[0])
    except (TypeError, ValueError):
        return 146


def available_chrome_majors() -> list[int]:
    """Chrome majors curl_cffi can actually impersonate, ascending."""
    try:
        import typing

        from curl_cffi.requests.impersonate import BrowserTypeLiteral

        majors = []
        for name in typing.get_args(BrowserTypeLiteral):
            if name.startswith("chrome") and name[6:].isdigit():
                majors.append(int(name[6:]))
        return sorted(set(majors))
    except Exception:
        return []


def impersonate_target() -> str:
    """
    The curl_cffi impersonation target that matches :data:`CHROME_MAJOR`.

    Deriving this rather than configuring it separately is the point. The
    declared version and the TLS fingerprint must agree -- a disagreement is
    the documented cause of ``206 GenericError`` -- and two independent env
    vars is an invitation to set one and forget the other. Setting
    ``CHROME_MAJOR`` alone now moves both.

    ``HD_CFFI_IMPERSONATE`` still overrides, for pinning an exact curl_cffi
    profile name deliberately.
    """
    explicit = os.getenv("HD_CFFI_IMPERSONATE", "").strip()
    if explicit:
        return explicit

    major = chrome_major_int()
    available = available_chrome_majors()
    if not available or major in available:
        # Either we cannot introspect curl_cffi, or it has an exact profile.
        # "chrome" is curl_cffi's alias for its newest build, which is the right
        # answer when CHROME_MAJOR tracks DEFAULT_CHROME.
        return f"chrome{major}" if major in available else "chrome"

    import logging

    logging.getLogger(__name__).warning(
        "curl_cffi has no chrome%s profile (it offers %s). The declared User-Agent "
        "and the TLS handshake cannot be made to agree, which is the documented "
        "cause of 206 GenericError. Set CHROME_MAJOR to one of the available "
        "versions.",
        major,
        ", ".join(str(m) for m in available[-6:]),
    )
    return "chrome"


# --------------------------------------------------------------------------
# Real-browser identity
#
# There are two fingerprint contexts in this codebase and they need opposite
# answers. An HTTP request through curl_cffi must declare the version curl_cffi
# *impersonates* (above). A launched Chrome must declare the version of the
# binary actually running, because that binary produces the TLS handshake
# itself -- overriding its User-Agent to some other version reintroduces exactly
# the mismatch that caused the 206s, just pointed the other way.
#
# The safest override is therefore usually no override at all: a browser left
# alone is self-consistent by construction.
# --------------------------------------------------------------------------

_CHROME_BINARIES = (
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Chromium.app/Contents/MacOS/Chromium",
    "google-chrome",
    "google-chrome-stable",
    "chromium",
    "chromium-browser",
)

_local_chrome_major_cache: int | None = None


def local_chrome_major() -> int | None:
    """
    Major version of the Chrome/Chromium actually installed, or None.

    Cached: this shells out, and the browser paths call it per worker.
    """
    global _local_chrome_major_cache
    if _local_chrome_major_cache is not None:
        return _local_chrome_major_cache or None

    override = os.getenv("HD_CHROME_VERSION", "").strip()
    if override:
        if override.isdigit():
            _local_chrome_major_cache = int(override)
            return _local_chrome_major_cache
        # A full version string ("146.0.7300.1"), a stray quote, or a typo. Warn
        # and auto-detect rather than raising: one caller used to do
        # int(os.getenv(...)) bare, so a malformed value took the whole cookie
        # fetch down instead of falling back.
        import logging

        logging.getLogger(__name__).warning(
            "Ignoring invalid HD_CHROME_VERSION=%r; auto-detecting the installed Chrome",
            override,
        )

    import re
    import subprocess

    for binary in _CHROME_BINARIES:
        try:
            proc = subprocess.run(
                [binary, "--version"], capture_output=True, text=True, timeout=5, check=False
            )
        except (OSError, subprocess.SubprocessError):
            continue
        match = re.search(r"(\d+)\.", (proc.stdout or proc.stderr or ""))
        if match:
            _local_chrome_major_cache = int(match.group(1))
            return _local_chrome_major_cache

    _local_chrome_major_cache = 0  # negative cache; don't re-shell every call
    return None


def local_chrome_user_agent() -> str | None:
    """
    A User-Agent matching the locally installed Chrome, or None if it cannot be
    determined.

    ``None`` means "do not override" -- let the browser send its own UA, which
    is guaranteed consistent with the TLS handshake it produces. Callers should
    treat None as "skip the --user-agent flag entirely" rather than falling back
    to a hardcoded version.
    """
    major = local_chrome_major()
    if not major:
        return None
    return (
        f"Mozilla/5.0 ({PLATFORM_UA}) AppleWebKit/537.36 (KHTML, like Gecko) "
        f"Chrome/{major}.0.0.0 Safari/537.36"
    )


def client_hint_headers() -> dict[str, str]:
    """The ``sec-ch-ua`` family, consistent with :data:`DESKTOP_USER_AGENT`."""
    return {
        "sec-ch-ua": SEC_CH_UA,
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": f'"{PLATFORM_HINT}"',
    }
