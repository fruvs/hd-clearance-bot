#!/usr/bin/env python3
"""
Self-contained proxy pool helpers.

These were previously imported from an unshipped module, which left proxy
support silently disabled: the import failed, ``load_proxies`` bound to
``None``, the pool stayed empty, and every request went out direct. When the
upstream then returned 403 the retry list was empty and the caller raised
``clearance source request failed: None``.

Keeping these here means the behaviour is the same on a fresh clone as it is
in a full deployment.
"""

from __future__ import annotations

import logging
import os
from typing import Dict, List, Optional

logger = logging.getLogger(__name__)

DEFAULT_PROXIES_FILE = os.path.join(os.path.dirname(__file__), "proxies.txt")


def load_proxies(filepath: Optional[str] = None) -> List[Dict[str, Optional[str]]]:
    """
    Read a proxy pool from ``filepath``, one proxy per line.

    Blank lines and ``#`` comments are skipped. Supported forms:

    * ``host:port``
    * ``host:port:username:password``
    * ``scheme://username:password@host:port``

    A missing file yields an empty pool rather than raising, so a deployment
    without proxies degrades to direct requests instead of failing to boot.
    Malformed lines are skipped with a warning; one bad line should not
    discard the rest of the pool.
    """
    if filepath is None:
        filepath = DEFAULT_PROXIES_FILE

    proxies: List[Dict[str, Optional[str]]] = []
    try:
        with open(filepath, "r", encoding="utf-8") as handle:
            for lineno, raw in enumerate(handle, 1):
                line = raw.strip()
                if not line or line.startswith("#"):
                    continue
                parsed = _parse_proxy_line(line)
                if parsed is None:
                    logger.warning("proxies: skipping malformed line %d in %s", lineno, filepath)
                    continue
                proxies.append(parsed)
    except FileNotFoundError:
        logger.info("proxies: %s not found; continuing without a proxy pool", filepath)
        return []
    except OSError as exc:
        logger.warning("proxies: could not read %s (%s); continuing without a pool", filepath, exc)
        return []

    logger.info("proxies: loaded %d from %s", len(proxies), filepath)
    return proxies


def _parse_proxy_line(line: str) -> Optional[Dict[str, Optional[str]]]:
    """Parse one proxy line into a dict, or return None if it is unusable."""
    if "://" in line:
        scheme, _, remainder = line.partition("://")
        credentials, _, hostport = remainder.rpartition("@")
        user, password = (credentials.split(":", 1) + [None])[:2] if credentials else (None, None)
        host, _, port = hostport.partition(":")
        if not host or not port:
            return None
        return {"host": host, "port": port, "user": user, "pass": password, "scheme": scheme}

    parts = line.split(":")
    if len(parts) >= 4:
        return {"host": parts[0], "port": parts[1], "user": parts[2],
                "pass": ":".join(parts[3:]), "scheme": "http"}
    if len(parts) == 2:
        return {"host": parts[0], "port": parts[1], "user": None, "pass": None, "scheme": "http"}
    return None


def format_proxy_url(proxy: Dict[str, Optional[str]]) -> str:
    """Render a parsed proxy as a URL suitable for requests/httpx."""
    scheme = proxy.get("scheme") or "http"
    user, password = proxy.get("user"), proxy.get("pass")
    if user and password:
        return f"{scheme}://{user}:{password}@{proxy['host']}:{proxy['port']}"
    return f"{scheme}://{proxy['host']}:{proxy['port']}"


def format_proxy_for_browser(proxy: Dict[str, Optional[str]]) -> str:
    """Render a parsed proxy for Chrome's ``--proxy-server`` flag, which takes no auth."""
    return f"{proxy['host']}:{proxy['port']}"


def redact_proxy_url(url: str) -> str:
    """Mask credentials in a proxy URL so it is safe to log."""
    if "://" not in url or "@" not in url:
        return url
    scheme, _, remainder = url.partition("://")
    _, _, hostport = remainder.rpartition("@")
    return f"{scheme}://***:***@{hostport}"
