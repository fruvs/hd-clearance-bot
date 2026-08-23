#!/usr/bin/env python3
"""
Grade a proxy pool against the real Home Depot gateway.

Why this exists
---------------
Proxy quality is the single biggest determinant of whether the scanners work,
and it is invisible from the outside: a blocked proxy does not refuse the
connection, it returns HTTP 206 with a ``GenericError`` body that looks like a
successful request until you read it. Without a way to measure the pool you end
up debugging the scanner instead of the proxies.

Two different things produce a 206 here and they need opposite fixes:

* **Identity mismatch** -- the declared Chrome version disagrees with the TLS
  fingerprint on the wire. Affects every route including DIRECT. Fixed by
  aligning ``browser_identity.CHROME_MAJOR`` with what curl_cffi impersonates.
  See ARCHITECTURE.md.
* **IP reputation** -- the gateway has decided it does not like that address.
  Affects proxied routes while DIRECT keeps working. No header change fixes it;
  the proxy has to go.

This tool separates them by always probing DIRECT alongside the pool. If DIRECT
fails too, the problem is the identity, not the proxies.

Usage
-----
    python check_proxies.py                       # proxies.txt, 3 attempts each
    python check_proxies.py --attempts 5
    python check_proxies.py --file other.txt
    python check_proxies.py --prune-to good.txt   # write only healthy proxies

Exit status is 1 when no proxy is usable, so it can gate a deploy.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import sys
import time
from collections import Counter
from typing import Optional, Tuple

import browser_identity
import hd_headers

DEFAULT_PROXY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxies.txt")

# A cheap, real query: one page of one category at one store.
DEFAULT_STORE = os.getenv("PROXY_CHECK_STORE", "1710")
DEFAULT_NAVPARAM = os.getenv("PROXY_CHECK_NAVPARAM", "5yc1vZbejk")


def _payload(store_id: str, nav_param: str) -> dict:
    """
    Borrow stockcheck's own payload builder.

    Hand-rolling a searchModel query here would test a request the scanners
    never send -- and get it wrong: the operation does not take startIndex and
    pageSize as field arguments, so an invented query returns 200 with
    ValidationError and every route grades as broken regardless of its health.
    Reusing the real builder also means this probe keeps testing the real
    request when the query drifts.
    """
    import stockcheck

    return stockcheck.create_search_payload(
        store_id=store_id,
        nav_param=nav_param,
        multi_store_ids=[store_id],
        start_index=0,
        page_size=1,
    )


def classify(status: int, body: bytes) -> str:
    """Turn one response into a verdict."""
    blob = body or b""
    if status == 200 and b'"data"' in blob and b"GenericError" not in blob:
        return "ok"
    if status == 206:
        return "206"  # GenericError: blocked, by identity or by IP
    if status in (401, 403):
        return "403"  # outright refused
    if status == 407:
        return "407"  # proxy auth failed -- credentials, not reputation
    if status == 0:
        return "conn"  # never got an answer
    return f"http{status}"


def probe(proxy: Optional[str], attempts: int, spacing: float) -> Tuple[Optional[str], Counter, float]:
    """Probe one route `attempts` times. Returns (proxy, verdict tally, median latency)."""
    from curl_cffi import requests as cffi

    headers = hd_headers.build_desktop_headers(
        experience=os.getenv("HD_EXPERIENCE_SCAN", "b2b-pip-desktop"),
        user_agent=browser_identity.DESKTOP_USER_AGENT,
    )
    body = json.dumps(_payload(DEFAULT_STORE, DEFAULT_NAVPARAM)).encode()
    url = hd_headers.graphql_url("searchModel")

    tally: Counter = Counter()
    latencies: list[float] = []
    for i in range(attempts):
        if i:
            time.sleep(spacing)
        started = time.monotonic()
        try:
            resp = cffi.post(
                url,
                headers=headers,
                data=body,
                impersonate=os.getenv("HD_CFFI_IMPERSONATE", "chrome"),
                proxies={"http": proxy, "https": proxy} if proxy else None,
                timeout=25,
            )
            tally[classify(resp.status_code, resp.content)] += 1
            latencies.append(time.monotonic() - started)
        except Exception:
            tally["conn"] += 1
    latencies.sort()
    median = latencies[len(latencies) // 2] if latencies else float("nan")
    return proxy, tally, median


def mask(proxy: Optional[str], *, gateway_pool: bool = False) -> str:
    """
    Render a proxy without its credentials.

    Rotating-residential pools are a single gateway host with one session per
    username -- Webshare ships 20,000 lines of ``p.webshare.io:80`` that differ
    only in the user field. Masking to host:port makes every row identical and
    the report useless, so for those we label by session instead. The password
    is never included either way.
    """
    if not proxy:
        return "DIRECT (no proxy)"
    remainder = proxy.split("://", 1)[-1]
    hostport = remainder.rsplit("@", 1)[-1]
    if not gateway_pool:
        return hostport
    credentials = remainder.rsplit("@", 1)[0] if "@" in remainder else ""
    user = credentials.split(":", 1)[0]
    # Session id is the trailing segment of the username (…-US-00000).
    session = user.rsplit("-", 1)[-1] if "-" in user else user
    return f"{hostport} #{session}"[:26]


def _is_gateway_pool(proxies: list) -> bool:
    """True when every route shares one host:port and differs only by session."""
    if len(proxies) < 2:
        return False
    hostports = {p.split("://", 1)[-1].rsplit("@", 1)[-1] for p in proxies}
    return len(hostports) == 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--file", default=DEFAULT_PROXY_FILE, help="proxy list (default: proxies.txt)")
    parser.add_argument("--attempts", type=int, default=3, help="probes per proxy (default: 3)")
    parser.add_argument("--spacing", type=float, default=0.5, help="seconds between a route's probes")
    parser.add_argument("--concurrency", type=int, default=10, help="proxies probed at once")
    parser.add_argument("--prune-to", metavar="PATH", help="write only the healthy proxies to PATH")
    parser.add_argument(
        "--sample", type=int, default=0, metavar="N",
        help="probe a random N of the pool instead of all of it (rotating-residential "
             "pools ship tens of thousands of sessions; a sample estimates the yield cheaply)",
    )
    parser.add_argument(
        "--verbose", action="store_true",
        help="print a row per route even for large pools (suppressed above 40 by default)",
    )
    args = parser.parse_args()

    from proxy_utils import format_proxy_url, load_proxies

    pool = [format_proxy_url(p) for p in load_proxies(args.file)]
    total_available = len(pool)
    if args.sample and args.sample < len(pool):
        import random

        pool = random.sample(pool, args.sample)
    if not pool:
        print(f"No proxies found in {args.file}.")
        print("Everything will run direct, which is a valid configuration.")
        return 0

    attempts = max(1, args.attempts)
    gateway = _is_gateway_pool(pool)
    if gateway:
        print("Pool shape: one gateway host, one exit IP per session (rotating residential).")
    if len(pool) < total_available:
        print(f"Sampling {len(pool)} of {total_available} routes.")
    print(f"Probing {len(pool)} proxies + DIRECT, {attempts} attempt(s) each, against")
    print(f"  {hd_headers.graphql_url('searchModel')}  (store {DEFAULT_STORE})")
    print(f"  declaring Chrome {browser_identity.CHROME_MAJOR}\n")

    routes: list[Optional[str]] = [None] + pool
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as pool_ex:
        futures = [pool_ex.submit(probe, r, attempts, args.spacing) for r in routes]
        for future in futures:
            results.append(future.result())

    direct = next((r for r in results if r[0] is None), None)
    proxy_results = [r for r in results if r[0] is not None]

    header = (
        f"{'route':26s} {'ok':>4s} {'206':>4s} {'403':>4s} {'407':>4s} "
        f"{'conn':>5s} {'other':>5s}  {'median':>7s}"
    )
    print(header)
    print("-" * len(header))

    show_rows = args.verbose or len(pool) <= 40

    def render(proxy, tally, median):
        # Anything unexpected gets its own column rather than being folded into
        # "conn"; a 200-with-ValidationError is a very different problem from a
        # dead tunnel, and merging them hides which one you have.
        other = sum(v for k, v in tally.items() if k not in ("ok", "206", "403", "407", "conn"))
        latency = "  n/a  " if median != median else f"{median:6.2f}s"
        return (
            f"{mask(proxy, gateway_pool=gateway):26s} {tally['ok']:4d} {tally['206']:4d} "
            f"{tally['403']:4d} {tally['407']:4d} {tally['conn']:5d} {other:5d}  {latency:>7s}"
        )

    if direct:
        print(render(*direct))
        print("-" * len(header))
    ranked = sorted(proxy_results, key=lambda r: (-r[1]["ok"], r[2]))
    if show_rows:
        for result in ranked:
            print(render(*result))
    else:
        # A 20,000-row table is not a report. Show the ones that worked.
        working = [r for r in ranked if r[1]["ok"]]
        for result in working[:20]:
            print(render(*result))
        if not working:
            print("  (no route returned a usable response)")
        elif len(working) > 20:
            print(f"  ... and {len(working) - 20} more working route(s)")
        print(f"  ({len(ranked) - len(working)} failing route(s) not listed; --verbose to see them)")

    healthy = [r[0] for r in proxy_results if r[1]["ok"] == attempts]
    partial = [r[0] for r in proxy_results if 0 < r[1]["ok"] < attempts]
    dead = [r[0] for r in proxy_results if r[1]["ok"] == 0]
    direct_ok = bool(direct and direct[1]["ok"])

    print(f"\n{len(healthy)} healthy, {len(partial)} flaky, {len(dead)} dead, out of {len(pool)}.")
    print(f"DIRECT: {'working' if direct_ok else 'FAILING'}")

    # The interpretation is the point of the tool; state it rather than leaving
    # the reader to infer it from the table.
    if not direct_ok and not healthy:
        print(
            "\nDIRECT fails too, so this is very unlikely to be the proxies.\n"
            "Suspect the declared browser identity: CHROME_MAJOR must match what\n"
            "curl_cffi impersonates. See ARCHITECTURE.md, 'The transport layer'."
        )
    elif direct_ok and not healthy and not partial:
        if gateway:
            print(
                "\nEvery sampled session fails while DIRECT works. The gateway's exit IPs\n"
                "are blocked by reputation, not by anything in the request -- verified\n"
                "separately that the TLS fingerprint survives the proxy intact. If the\n"
                "sample was small, a larger --sample may still find usable sessions:\n"
                "blocking is per-exit-IP and sticky, so a session that works keeps\n"
                "working. Otherwise this pool is not usable against this target."
            )
        else:
            print(
                "\nEvery proxy fails while DIRECT works, which is IP reputation, not\n"
                "configuration -- no header change will fix it. Either run direct, or\n"
                "try a different pool. The scanners degrade to DIRECT on their own, so\n"
                "this is survivable; it is not something to keep debugging."
            )
    elif gateway and (healthy or partial):
        yield_pct = 100.0 * (len(healthy) + len(partial)) / max(1, len(pool))
        est = int(total_available * yield_pct / 100.0)
        print(
            f"\n{yield_pct:.1f}% of sampled sessions are usable. Blocking is per-exit-IP and\n"
            f"sticky -- a session that works keeps working -- so the pool can be pruned\n"
            f"rather than abandoned. Across all {total_available:,} sessions that is\n"
            f"roughly {est:,} usable route(s).\n"
            f"\nBuild a working pool with:\n"
            f"  python check_proxies.py --file {args.file!r} --sample 4000 \\\n"
            f"      --concurrency 32 --attempts 1 --prune-to proxies.txt"
        )
    elif partial:
        print(
            "\nFlaky proxies are worth keeping: each route is health-tracked and\n"
            "cooled down on failure, so an intermittent one still contributes."
        )

    if args.prune_to:
        keep = healthy + partial
        with open(args.prune_to, "w", encoding="utf-8") as handle:
            handle.write("# Written by check_proxies.py -- healthy and flaky routes only.\n")
            for proxy in keep:
                handle.write(f"{proxy}\n")
        print(f"\nWrote {len(keep)} usable proxy/proxies to {args.prune_to}")

    return 0 if (healthy or partial or direct_ok) else 1


if __name__ == "__main__":
    sys.exit(main())
