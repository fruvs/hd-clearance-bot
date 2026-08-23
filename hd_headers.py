#!/usr/bin/env python3
# Lightweight header helpers for Home Depot GraphQL

from __future__ import annotations

import json
import os
import random
import uuid

import browser_identity
from typing import Dict, Optional

# Use www.homedepot.com gateway - more reliable than apionline
HD_API_BASE = os.getenv(
    "HD_API_BASE",
    "https://www.homedepot.com/federation-gateway/graphql",
).rstrip("?")

# Desktop Chrome user agent - works better than mobile for this API.
# Sourced from browser_identity so the UA, the sec-ch-ua client hints and the
# TLS fingerprint curl_cffi presents all claim the same Chrome version.
DEFAULT_DESKTOP_UA = browser_identity.DESKTOP_USER_AGENT

# Keep mobile UA as fallback option
DEFAULT_MOBILE_UA = browser_identity.MOBILE_USER_AGENT

# Apollo client identifiers (mobile app)
APOLLO_CLIENT_NAME = os.getenv("HD_APOLLO_CLIENT_NAME", "com.thehomedepot.homedepot-apollo-ios")
APOLLO_CLIENT_VERSION = os.getenv("HD_APOLLO_CLIENT_VERSION", "7.58.0-15")

# Desktop experience works better
DEFAULT_EXPERIENCE_SEARCH = os.getenv("HD_EXPERIENCE_SEARCH", "general-merchandise")
DEFAULT_EXPERIENCE_PDP = os.getenv("HD_EXPERIENCE_PDP", "b2b-pip-desktop")
DEFAULT_X_HD_DC = os.getenv("HD_X_HD_DC", "origin")

# Per-process user ID: when HD_X_USER_ID is set every process shares the same
# identity; when unset each subprocess (scanner) gets a fresh UUID, which helps
# avoid fingerprinting across concurrent scans.  This is intentional.
_X_USER_ID = os.getenv("HD_X_USER_ID") or str(uuid.uuid4()).upper()
_X_API_COOKIES = os.getenv("HD_X_API_COOKIES") or json.dumps({"x-user-id": _X_USER_ID})


def graphql_url(opname: str) -> str:
    return f"{HD_API_BASE}?opname={opname}"


def current_url_for_nav(nav_param: Optional[str]) -> str:
    if not nav_param:
        return os.getenv("HD_X_CURRENT_URL", "/")
    np = nav_param.strip()
    if np.startswith("N-"):
        np = np[2:]
    return f"/b/N-{np}"


def current_url_for_item(item_id: Optional[str]) -> str:
    if not item_id:
        return os.getenv("HD_X_CURRENT_URL", "/")
    return f"/p/{item_id}"


def new_cloud_trace_context() -> str:
    trace_id = (uuid.uuid4().hex + uuid.uuid4().hex)[:32]
    span_id = random.randint(1, 2**63 - 1)
    return f"{trace_id}/{span_id};o=1"


def build_mobile_headers(
    *,
    current_url: Optional[str] = None,
    experience: Optional[str] = None,
    user_agent: Optional[str] = None,
    include_trace: bool = True,
    include_apollo: bool = True,
    operation_name: Optional[str] = None,
    extra: Optional[Dict[str, str]] = None,
) -> Dict[str, str]:
    """
    Build headers for Home Depot GraphQL requests (mobile style).
    Note: Desktop headers (build_desktop_headers) work more reliably.
    """
    headers = {
        "accept": "*/*",
        "accept-encoding": "gzip, deflate, br",
        "accept-language": "en-US,en;q=0.9",
        "content-type": "application/json",
        "origin": "https://www.homedepot.com",
        "referer": "https://www.homedepot.com/",
        "user-agent": user_agent or DEFAULT_MOBILE_UA,
        "x-experience-name": experience or DEFAULT_EXPERIENCE_SEARCH,
        "x-hd-dc": DEFAULT_X_HD_DC,
        "x-api-cookies": _X_API_COOKIES,
        "x-current-url": current_url or os.getenv("HD_X_CURRENT_URL", "/"),
    }

    # Apollo headers are critical for the federation gateway to route requests properly
    if include_apollo:
        headers["apollographql-client-name"] = APOLLO_CLIENT_NAME
        headers["apollographql-client-version"] = APOLLO_CLIENT_VERSION

    # Operation-specific headers
    if operation_name:
        headers["x-apollo-operation-name"] = operation_name
        headers["x-apollo-operation-type"] = "query"

    if include_trace:
        headers["x-cloud-trace-context"] = new_cloud_trace_context()
    if extra:
        headers.update(extra)
    return headers


def build_desktop_headers(
    *,
    experience: Optional[str] = None,
    user_agent: Optional[str] = None,
    extra: Optional[Dict[str, str]] = None,
) -> Dict[str, str]:
    """
    Build headers for Home Depot GraphQL requests (desktop Chrome style).

    This approach works more reliably than mobile headers because:
    - Uses www.homedepot.com endpoint (same-origin)
    - Includes sec-ch-ua and sec-fetch-* headers that browsers send
    - Uses B2B customer type headers
    """
    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9",
        "content-type": "application/json",
        "dnt": "1",
        "origin": "https://www.homedepot.com",
        "referer": "https://www.homedepot.com",
        **browser_identity.client_hint_headers(),
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": user_agent or DEFAULT_DESKTOP_UA,
        "x-customer-role": "ADMIN",
        "x-customer-type": "B2B",
        "x-debug": "false",
        "x-experience-name": experience or DEFAULT_EXPERIENCE_PDP,
        "priority": "u=1, i",
    }
    if extra:
        headers.update(extra)
    return headers
