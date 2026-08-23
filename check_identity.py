#!/usr/bin/env python3
"""
Find a browser identity the gateway currently accepts.

Why this exists
---------------
ARCHITECTURE.md documents that the declared Chrome version, the ``sec-ch-ua``
client hints and the TLS fingerprint must agree, or every request returns
``206 GenericError``. That is true, and it is not the whole story.

The gateway also scores the fingerprint *itself*, and retires them. Measured
2026-08-20 inside a single session: ``chrome146`` -- curl_cffi's newest profile,
and therefore the one every scraper defaults to -- served hundreds of successful
requests and then began returning 206 on every request. Direct, and through
unrelated residential proxies, from IPs that had been working seconds earlier.
Nothing about the request changed. Switching to ``chrome131`` restored 200s
immediately from the very address that looked "blocked".

So a sudden, total 206 is far more likely to be a burned fingerprint than a
burned IP, and the fix is a config change rather than buying proxies. This tool
tells you which it is, and what to switch to.

Usage
-----
    python check_identity.py                 # test every consistent identity
    python check_identity.py --through-proxy http://user:pass@host:port
    python check_identity.py --quick         # a handful of likely candidates

Then put the winner in .env:

    CHROME_MAJOR=131

That single value moves the User-Agent, the client hints and the impersonated
TLS profile together -- see browser_identity.impersonate_target().
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Optional

import browser_identity
import hd_headers


def _headers_for(major: int) -> dict:
    """A self-consistent desktop header set declaring `major`."""
    headers = hd_headers.build_desktop_headers(
        experience="b2b-pip-desktop",
        user_agent=(
            f"Mozilla/5.0 ({browser_identity.PLATFORM_UA}) AppleWebKit/537.36 "
            f"(KHTML, like Gecko) Chrome/{major}.0.0.0 Safari/537.36"
        ),
    )
    headers["sec-ch-ua"] = (
        f'"Google Chrome";v="{major}", "Chromium";v="{major}", "Not A(Brand";v="24"'
    )
    return headers


def _probe(major: int, proxy: Optional[str], attempts: int, spacing: float) -> tuple[int, str]:
    """Try one identity `attempts` times. Returns (successes, last verdict)."""
    from curl_cffi import requests as cffi

    import stockcheck

    payload = stockcheck.create_search_payload("1710", "5yc1vZbejk", ["1710"], 0, 24)
    body = json.dumps(payload).encode()
    headers = _headers_for(major)
    url = hd_headers.graphql_url("searchModel")

    ok = 0
    verdict = "?"
    for i in range(attempts):
        if i:
            time.sleep(spacing)
        try:
            resp = cffi.post(
                url,
                headers=headers,
                data=body,
                impersonate=f"chrome{major}",
                timeout=25,
                proxies={"http": proxy, "https": proxy} if proxy else None,
            )
            blob = resp.content or b""
            if resp.status_code == 200 and b'"data"' in blob and b"GenericError" not in blob:
                ok += 1
                verdict = "200 OK"
            elif resp.status_code == 206:
                verdict = "206 GenericError"
            else:
                verdict = f"HTTP {resp.status_code}"
        except Exception as exc:  # noqa: BLE001 - any failure is just "no"
            verdict = f"{type(exc).__name__}"
    return ok, verdict


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--attempts", type=int, default=2, help="probes per identity (default 2)")
    parser.add_argument("--spacing", type=float, default=1.0, help="seconds between probes")
    parser.add_argument("--through-proxy", metavar="URL", help="test via this proxy instead of direct")
    parser.add_argument(
        "--quick", action="store_true",
        help="test only a spread of likely candidates rather than every profile",
    )
    args = parser.parse_args()

    majors = browser_identity.available_chrome_majors()
    if not majors:
        print("Could not enumerate curl_cffi's profiles; is curl_cffi installed?")
        return 1

    if args.quick:
        # Newest is the most-burned; spread across the range instead.
        majors = [m for m in majors if m >= 110][-8:]

    current = browser_identity.chrome_major_int()
    print(f"Testing {len(majors)} identity/identities against {hd_headers.graphql_url('searchModel')}")
    print(f"Currently configured: CHROME_MAJOR={current}")
    print(f"Route: {'proxy' if args.through_proxy else 'direct'}\n")

    print(f"{'identity':16s} {'ok':>5s}  verdict")
    print("-" * 46)
    working = []
    for major in majors:
        ok, verdict = _probe(major, args.through_proxy, max(1, args.attempts), args.spacing)
        marker = "  <-- current" if major == current else ""
        if ok == args.attempts:
            working.append(major)
        print(f"chrome{major:<10d} {ok:>2d}/{args.attempts:<2d}  {verdict}{marker}")

    print()
    if not working:
        print(
            "No identity worked. That points away from the fingerprint:\n"
            "  - if you tested through a proxy, retry direct to isolate the IP\n"
            "  - if direct also fails everywhere, the gateway may have changed the\n"
            "    query shape; re-capture tests/fixtures/ and check for schema drift"
        )
        return 1

    # Prefer a working version that is not the newest available: the newest is
    # curl_cffi's default, so it is what unmodified scrapers present, and it is
    # retired first.
    newest = max(majors)
    preferred = next((m for m in reversed(working) if m != newest), working[-1])
    print(f"Working: {', '.join(f'chrome{m}' for m in working)}")
    print(f"\nRecommended -- put this in .env:\n\n    CHROME_MAJOR={preferred}\n")
    if preferred != current:
        print(f"(currently {current}, which {'works too' if current in working else 'is NOT working'})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
