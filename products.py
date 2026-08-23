#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from __future__ import annotations

import argparse
import asyncio
import base64
import fcntl
import inspect
import json
import logging
logger = logging.getLogger(__name__)
import os
import random
import select
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote, urlsplit

import browser_identity
from hd_headers import build_desktop_headers, DEFAULT_DESKTOP_UA, HD_API_BASE

# Optional: uvloop for faster event loop startup
try:
    import uvloop  # optional acceleration
    HAVE_UVLOOP = True
except Exception:
    HAVE_UVLOOP = False

try:
    import httpx
    HAVE_HTTPX = True
except ImportError:
    HAVE_HTTPX = False
    import requests

# Preferred transport.
#
# The gateway fingerprints the TLS handshake, so the client library decides
# whether a request works at all -- headers cannot compensate. Measured against
# these operations with an identical header set: httpx returns 206 GenericError,
# curl_cffi (impersonating Chrome) returns 200.
#
# That was costing real data rather than merely being untidy. An end-to-end
# /getdeals run over httpx enriched 1 of 4 clearance signals and lost the other
# 3 to "HTTP 206: GenericError" -- and this is the stage that builds the Discord
# cards, so those items simply never reached the user.
#
# itemsearchworking, find_stores and hd_scan already used curl_cffi;
# products.py and stockcheck.py were the two that had not caught up.
try:
    from curl_cffi import requests as curl_cffi_requests
    HAVE_CURL_CFFI = True
except ImportError:
    HAVE_CURL_CFFI = False

CFFI_IMPERSONATE = browser_identity.impersonate_target()
# Escape hatch: HD_HTTP_TRANSPORT=curl or =httpx restores the older behaviours.
_HTTP_TRANSPORT = os.getenv("HD_HTTP_TRANSPORT", "curl_cffi").strip().lower()
PREFER_CURL_CFFI = HAVE_CURL_CFFI and _HTTP_TRANSPORT in ("curl_cffi", "curlcffi", "cffi")


def _is_cffi_session(client: Any) -> bool:
    return HAVE_CURL_CFFI and isinstance(client, curl_cffi_requests.AsyncSession)

# ---------------------------------------------------------------------------
# Constants & Endpoints
# ---------------------------------------------------------------------------
# Use www.homedepot.com endpoint - more reliable than apionline
HD_BASE = HD_API_BASE
PRODUCT_URL = f"{HD_BASE}?opname=ProductModel"
PENNY_URL = f"{HD_BASE}?opname=productClientOnlyProduct"
AISLEBAY_URL = f"{HD_BASE}?opname=aislebay"
MPI_URL = f"{HD_BASE}?opname=mediaPriceInventory"

# A run that was refused is not a store with nothing in it. Enrichment used to
# write an empty list "to maintain contract" and exit 0, so a gateway that
# Access-Denied every request produced a link to an empty page -- and charged
# the user a weekly quota slot for it. Measured live: 482 Access Denied
# responses, exit 0, a 2-byte "[]" result, from a scan that had found 985
# clearance signals. Same exit code as stockcheck's, for the same reason.
EXIT_ALL_BLOCKED = 3

# Fraction of the clearance signals that must come back with details before the
# enrichment counts as an answer. Individual items legitimately drop out (a
# delisted SKU), but a run that resolves almost none of them was refused.
ENRICH_MIN_COVERAGE = float(os.getenv("ENRICH_MIN_COVERAGE", "0.5"))


class EnrichmentBlockedError(RuntimeError):
    """Raised when enrichment resolved too little of the input to be an answer."""


class TransportRefused(Exception):
    """
    One request the gateway refused rather than answered.

    Distinct from a transient error because the retry budget is worthless
    against it: five attempts with exponential backoff spend seconds to be
    refused five times. Measured, that is where a blocked enrichment spent 322
    seconds before giving up -- time the browser fallback could have spent
    actually fetching the data.
    """


# Statuses that mean the gateway rejected us rather than answered us.
ENRICH_BLOCKED_STATUSES = frozenset({206, 401, 403, 407, 429})

# How many refusals before we stop asking. The point is to reach the browser
# fallback quickly, not to prove the block exhaustively.
ENRICH_BLOCK_ABORT_AFTER = int(os.getenv("ENRICH_BLOCK_ABORT_AFTER", "40"))


class _TransportBlockWatch:
    """Notices that the API transport has stopped answering, while it happens."""

    def __init__(self) -> None:
        self.ok = 0
        self.blocked = 0
        self.tripped = False

    def record_ok(self) -> None:
        self.ok += 1

    def record_blocked(self) -> None:
        self.blocked += 1

    def should_abort(self) -> bool:
        # Refusals must outnumber answers, so a healthy run with a scattering
        # of 403s is never mistaken for a blocked one.
        return self.blocked >= ENRICH_BLOCK_ABORT_AFTER and self.blocked > self.ok


_BLOCK_WATCH = _TransportBlockWatch()


def _check_transport_status(status_code, resp_text: str = "") -> None:
    """
    Classify one response: answered, refused, or broken.

    Raising TransportRefused rather than a generic Exception is what stops the
    retry loop from spending its budget on a request that will be refused
    identically five times over.
    """
    code = int(status_code or 0)
    if code == 200:
        _BLOCK_WATCH.record_ok()
        return

    text = resp_text or ""
    if code in ENRICH_BLOCKED_STATUSES or "Access Denied" in text:
        _BLOCK_WATCH.record_blocked()
        if _BLOCK_WATCH.should_abort() and not _BLOCK_WATCH.tripped:
            _BLOCK_WATCH.tripped = True
            logging.error(
                "Enrichment transport is being refused (%d refusals against %d answers). "
                "Stopping so the caller can fall back to browser mode.",
                _BLOCK_WATCH.blocked, _BLOCK_WATCH.ok,
            )
        if _BLOCK_WATCH.tripped:
            raise EnrichmentBlockedError(
                f"transport refused: {_BLOCK_WATCH.blocked} refusals, {_BLOCK_WATCH.ok} answers"
            )
        raise TransportRefused(f"HTTP {code}: {text[:200]}")

    raise Exception(f"HTTP {code}: {text[:200]}")


DEFAULT_MAX_WORKERS = 400   # higher concurrency per store
DEFAULT_MPI_CHUNK = 25      # fewer MPI calls, larger batch size

# Speed / feature toggles (set from CLI)
SKIP_AISLEBAY: bool = False
SKIP_MPI: bool = False
MPI_CHUNK: int = DEFAULT_MPI_CHUNK

# ---------------------------------------------------------------------------
# Global (set per run)
# ---------------------------------------------------------------------------
DEBUG_MODE = False
COOKIE_HEADER: Optional[str] = None
X_USER_ID: Optional[str] = None
X_THD_TOKEN: Optional[str] = None
RUN_ID: str = uuid.uuid4().hex

HTTP_LOG_BODY_LIMIT = int(os.getenv("HD_HTTP_LOG_BODY_LIMIT", "50000"))
# Single source of truth for the transport; see the note by the curl_cffi
# import. HD_HTTP_TRANSPORT was previously read twice with two different
# defaults, so the two disagreed about which transport was in use and the
# loser's branch was simply unreachable.
HTTP_TRANSPORT = _HTTP_TRANSPORT  # curl_cffi | curl | httpx | requests

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

def generate_run_identity() -> None:
    """Load request identity from environment for this run."""
    global COOKIE_HEADER, X_USER_ID, X_THD_TOKEN, RUN_ID
    RUN_ID = uuid.uuid4().hex
    COOKIE_HEADER = os.getenv("HD_COOKIE") or COOKIE_HEADER
    X_USER_ID = os.getenv("HD_USER_ID") or X_USER_ID
    X_THD_TOKEN = os.getenv("HD_X_THD_CUSTOMER_TOKEN") or X_THD_TOKEN

def mask_headers_for_log(h: Dict[str, str]) -> Dict[str, str]:
    if not h:
        return {}
    red = dict(h)
    for k in list(red.keys()):
        lk = k.lower()
        if lk in ("cookie", "authorization", "x-thd-customer-token", "x-api-cookies", "x-user-id", "set-cookie"):
            v = str(red[k])
            red[k] = (v[:8] + "…(redacted)") if v else "(redacted)"
    return red

def _truncate_text(text: str, limit: int) -> Tuple[str, bool, int]:
    if not isinstance(text, str):
        text = "" if text is None else str(text)
    n = len(text)
    if limit <= 0 or n <= limit:
        return text, False, n
    return text[:limit], True, n

def _safe_json_dumps(obj: Any) -> str:
    try:
        return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str)
    except Exception:
        try:
            return json.dumps(str(obj), ensure_ascii=False)
        except Exception:
            return str(obj)

def _extract_opname(url: str, json_body: Optional[Dict[str, Any]]) -> Optional[str]:
    if isinstance(json_body, dict):
        op = json_body.get("operationName")
        if op:
            return str(op)
    if isinstance(url, str) and "opname=" in url:
        try:
            return url.split("opname=", 1)[1].split("&", 1)[0]
        except Exception:
            return None
    return None

def _log_http_exchange(
    *,
    method: str,
    url: str,
    headers: Dict[str, str],
    json_body: Optional[Dict[str, Any]],
    proxy_url: Optional[str],
    attempt: int,
    status_code: Optional[int],
    response_headers: Optional[Dict[str, str]],
    response_text: Optional[str],
    elapsed_ms: float,
    error: Optional[str] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> None:
    if not logging.getLogger().isEnabledFor(logging.DEBUG):
        return
    req_id = uuid.uuid4().hex
    body_text = _safe_json_dumps(json_body) if json_body is not None else None
    body_text, body_trunc, body_len = _truncate_text(body_text or "", HTTP_LOG_BODY_LIMIT)
    resp_text = response_text if isinstance(response_text, str) else ("" if response_text is None else str(response_text))
    resp_text, resp_trunc, resp_len = _truncate_text(resp_text, HTTP_LOG_BODY_LIMIT)

    rec: Dict[str, Any] = {
        "ts": time.time(),
        "run_id": RUN_ID,
        "req_id": req_id,
        "method": method,
        "url": url,
        "opname": _extract_opname(url, json_body),
        "proxy": proxy_url,
        "attempt": attempt,
        "request_headers": mask_headers_for_log(headers),
        "request_body": body_text if json_body is not None else None,
        "request_body_len": body_len if json_body is not None else 0,
        "request_body_truncated": bool(body_trunc) if json_body is not None else False,
        "status_code": status_code,
        "response_headers": mask_headers_for_log(response_headers or {}),
        "response_text": resp_text,
        "response_text_len": resp_len,
        "response_text_truncated": bool(resp_trunc),
        "elapsed_ms": round(float(elapsed_ms), 1),
    }
    if error:
        rec["error"] = error
    if extra:
        rec["extra"] = extra
    logging.debug(_safe_json_dumps({"http_exchange": rec}))

def _parse_headers_from_dump(head: str) -> Dict[str, str]:
    """
    Parse a raw curl -D header dump into a dict, keeping only the last response block.
    """
    out: Dict[str, str] = {}
    if not head:
        return out
    for line in head.splitlines():
        if line.startswith("HTTP/"):
            out = {}
            continue
        if ":" in line:
            k, v = line.split(":", 1)
            out[k.strip()] = v.strip()
    return out

def _curl_post_json(
    url: str,
    headers: Dict[str, str],
    json_body: Dict[str, Any],
    proxy_url: Optional[str],
) -> Tuple[int, Dict[str, str], str, str]:
    cmd = ["curl", "--http2", "-sS", "-D", "-", "-X", "POST", url]
    if proxy_url:
        cmd += ["--proxy", proxy_url]
    for k, v in headers.items():
        cmd += ["-H", f"{k}: {v}"]

    body = json.dumps(json_body, separators=(",", ":"), ensure_ascii=False)
    try:
        p = subprocess.run(
            cmd + ["--data-binary", "@-"],
            input=body.encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=20,
        )
    except subprocess.TimeoutExpired as e:
        return 0, {}, "", f"TimeoutExpired: {e}"

    stdout_text = p.stdout.decode("utf-8", "replace")
    stderr_text = p.stderr.decode("utf-8", "replace")

    # Split headers/body
    head = ""
    resp_body_raw = stdout_text
    if "\r\n\r\n" in stdout_text:
        parts = stdout_text.split("\r\n\r\n")
        head = "\r\n\r\n".join(parts[:-1])
        resp_body_raw = parts[-1]
    elif "\n\n" in stdout_text:
        parts = stdout_text.split("\n\n")
        head = "\n\n".join(parts[:-1])
        resp_body_raw = parts[-1]

    status = 0
    for line in head.splitlines():
        if line.startswith("HTTP/"):
            try:
                status = int(line.split()[1])
            except Exception:
                pass

    return status, _parse_headers_from_dump(head), resp_body_raw, stderr_text

def safe_get(d: Any, path: List[str], default=None):
    cur = d
    for k in path:
        if isinstance(cur, dict) and k in cur:
            cur = cur[k]
        else:
            return default
    return cur

def parse_percentage_off(percentage_str):
    if not isinstance(percentage_str, str):
        return 0.0
    s = percentage_str.strip()
    if s.endswith("%"):
        s = s[:-1]
    try:
        return float(s)
    except ValueError:
        return 0.0

# ---------------------------------------------------------------------------
# Headers
# ---------------------------------------------------------------------------
DEFAULT_B2B_PIP_USER_AGENT = os.getenv("HD_USER_AGENT", DEFAULT_DESKTOP_UA)

def _build_base_headers(experience: str) -> Dict[str, str]:
    """Build desktop Chrome headers which work more reliably than mobile."""
    h = build_desktop_headers(
        experience=experience,
        user_agent=DEFAULT_B2B_PIP_USER_AGENT,
    )
    if COOKIE_HEADER:
        h["Cookie"] = COOKIE_HEADER
    if X_THD_TOKEN:
        h["x-thd-customer-token"] = X_THD_TOKEN
    return h

def build_product_headers(item_id: Optional[str] = None) -> Dict[str, str]:
    return _build_base_headers(
        experience=os.getenv("HD_EXPERIENCE_PDP", "b2b-pip-desktop"),
    )

def build_penny_headers(item_id: Optional[str] = None) -> Dict[str, str]:
    return _build_base_headers(
        experience=os.getenv("HD_EXPERIENCE_PDP", "b2b-pip-desktop"),
    )

def build_aislebay_headers(item_id: Optional[str] = None) -> Dict[str, str]:
    return _build_base_headers(
        experience=os.getenv("HD_EXPERIENCE_PDP", "b2b-pip-desktop"),
    )

def build_mpi_headers(item_id: Optional[str] = None) -> Dict[str, str]:
    return _build_base_headers(
        experience=os.getenv("HD_EXPERIENCE_PDP", "b2b-pip-desktop"),
    )

# ---------------------------------------------------------------------------
# Response Shim for requests fallback
# ---------------------------------------------------------------------------
class _RespShim:
    def __init__(self, status_code: int, json_data: dict, text: str = ""):
        self.status_code = status_code
        self._json = json_data
        self.text = text
    def raise_for_status(self):
        if not (200 <= self.status_code < 300):
            raise Exception(f"HTTP {self.status_code}: {self.text[:200]}")
    def json(self):
        return self._json

# ---------------------------------------------------------------------------
# Payload builders
# ---------------------------------------------------------------------------

DEFAULT_LOYALTY_MEMBERSHIP_INPUT = {
    "svocID": os.getenv("HD_SVOC_ID", ""),
    "programTiers": [
        {"tier": "d3c70f2d-10bc-46c0-946a-198a957880f4", "program": "2"},
        {"tier": "5f596644-9457-4f0c-8c54-1db11fb26e83", "program": "7"},
        {"tier": "bc70df95-8342-41f5-b637-99b058478e2e", "program": "647"},
        {"tier": "428699cb-a8c3-432d-954b-dc957b80853a", "program": "1027"},
        {"tier": "153d3233-5135-4531-84ee-8c4d75984d6b", "program": "539"},
        {"tier": "b9369931-793d-4f55-8681-c1ff194886f6", "program": "1905"},
        {"tier": "5e47b3a2-a9d3-4fe8-9edd-5829e7ef4656", "program": "608"},
    ],
}

PRODUCT_CLIENT_ONLY_QUERY = """
query productClientOnlyProduct(
  $itemId: String!,
  $dataSource: String,
  $loyaltyMembershipInput: LoyaltyMembershipInput,
  $storeId: String,
  $isBrandPricingPolicyCompliant: Boolean,
  $skipSpecificationGroup: Boolean = false,
  $configId: String,
  $skipPaintDetails: Boolean = true,
  $zipCode: String,
  $quantity: Int,
  $skipInstallServices: Boolean = true,
  $skipKPF: Boolean = false,
  $skipSubscribeAndSave: Boolean = false,
  $skipFavoriteCount: Boolean = false
) {
  product(itemId: $itemId, dataSource: $dataSource, loyaltyMembershipInput: $loyaltyMembershipInput) {
    itemId
    identifiers {
      canonicalUrl
      brandName
      productLabel
      storeSkuNumber
      upc
      upcGtin13
    }
    pricing(storeId: $storeId, isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant) {
      value
      original
      unitOfMeasure
      clearance {
        value
        dollarOff
        percentageOff
        unitsClearancePrice
      }
    }
    fulfillment(storeId: $storeId, zipCode: $zipCode, quantity: $quantity) {
      anchorStoreStatusType
      onlineStoreStatusType
      fulfillmentOptions {
        fulfillable
        type
        services {
          type
          locations {
            locationId
            inventory {
              isOutOfStock
              quantity
              isInStock
              isLimitedQuantity
              isUnavailable
            }
          }
        }
      }
    }
    media {
      images {
        url
        type
        subType
        sizes
      }
    }
    specificationGroup @skip(if: $skipSpecificationGroup) {
      specTitle
      specifications { specName specValue }
    }
    paintDetails(configId: $configId, storeId: $storeId) @skip(if: $skipPaintDetails) {
      brandLogo
      colorType
      colorDisplayName
    }
    installServices(storeId: $storeId, zipCode: $zipCode) @skip(if: $skipInstallServices) {
      scheduleAMeasure
    }
    keyProductFeatures @skip(if: $skipKPF) {
      keyProductFeaturesItems {
        features { name value }
      }
    }
    subscription @skip(if: $skipSubscribeAndSave) {
      defaultfrequency
      discountPercentage
      subscriptionEnabled
    }
    favoriteDetail @skip(if: $skipFavoriteCount) {
      count
    }
  }
}
""".strip()

def payload_product_client_only(item_id: str, store_id: str, zip_code: str) -> Dict[str, Any]:
    return {
        "operationName": "productClientOnlyProduct",
        "variables": {
            "skipSpecificationGroup": False,
            "skipPaintDetails": True,
            "skipInstallServices": True,
            "skipKPF": False,
            "skipSubscribeAndSave": False,
            "skipFavoriteCount": False,
            "isBrandPricingPolicyCompliant": True,
            "itemId": str(item_id),
            "loyaltyMembershipInput": DEFAULT_LOYALTY_MEMBERSHIP_INPUT,
            "storeId": str(store_id),
            "zipCode": str(zip_code),
        },
        "query": PRODUCT_CLIENT_ONLY_QUERY,
    }

def payload_clearance(item_id, store_id, zip_code, near_by_stores):
    return payload_product_client_only(item_id, store_id, zip_code)

def payload_penny(item_id, store_id, zip_code, near_by_stores):
    return payload_product_client_only(item_id, store_id, zip_code)


# ---------------------------------------------------------------------------
# Fast summary helpers
# ---------------------------------------------------------------------------

def _stock_from_summary(summary: Dict[str, Any], target_store: str) -> Tuple[List[Dict[str, Any]], int]:
    """Build Stock Information[] and total in-store quantity for the target store from a lightweight summary line."""
    stock_info: List[Dict[str, Any]] = []
    total_for_store = 0
    fulfillment = summary.get("fulfillment") or {}
    for opt in fulfillment.get("fulfillmentOptions") or []:
        opt_type = opt.get("type")
        for svc in opt.get("services") or []:
            for loc in svc.get("locations") or []:
                loc_id = str(loc.get("locationId"))
                inv = (loc.get("inventory") or {})
                qty = inv.get("quantity", 0) or 0
                in_stock = bool(inv.get("isInStock", False))
                stock_info.append({
                    "Fulfillment Type": opt_type,
                    "Location ID": loc_id,
                    "In Stock": in_stock,
                    "Quantity": qty,
                })
                # Count only the target store's inventory (ignore online/warehouse)
                if loc_id == str(target_store):
                    try:
                        total_for_store += int(qty)
                    except Exception:
                        pass
    return stock_info, total_for_store
async def fast_fetch_from_summary_line(
    summary_line: Dict[str, Any],
    store_id: str,
    zip_code: str,
    client_pool: ClientPool,
    proxy_pool: Optional[ProxyPool],
) -> Optional[Dict[str, Any]]:
    """
    Use productClientOnlyProduct (penny endpoint) to get identifiers + images quickly,
    then merge the already-known price/stock from the first pass summary.
    Skips Aisle/Bay and extra calls for speed.
    """
    item_id = str(summary_line.get("itemId") or "")
    if not item_id:
        return None

    # Call penny endpoint to get identifiers + media
    try:
        proxy_url = await (proxy_pool.pick() if proxy_pool else None)
        client = await client_pool.get_client(proxy_url)
        data = await _post_json(
            client,
            PENNY_URL,
            build_penny_headers(item_id),
            {
                "operationName": "productClientOnlyProduct",
                "variables": {"itemId": item_id, "storeId": store_id, "zipCode": zip_code, "nearByStores": []},
                "query": payload_penny(item_id, store_id, zip_code, []).get("query"),
            },
            context={"mode": "fast_summary", "itemId": item_id, "storeId": store_id, "zipCode": zip_code},
        )
    except Exception:
        # As a last resort, build a minimal card from summary only
        data = {}

    product = safe_get(data, ["data", "product"], {}) or {}
    identifiers = safe_get(product, ["identifiers"], {}) or {}
    media = safe_get(product, ["media", "images"], []) or []

    images: List[str] = []
    for img in (media or []):
        u = img.get("url", "")
        if "<SIZE>" in u:
            u = u.replace("<SIZE>", "400")
        if u:
            images.append(u)

    pricing = summary_line.get("pricing") or {}
    stock_info, total_qty = _stock_from_summary(summary_line, store_id)

    info: Dict[str, Any] = {
        "Type": "summary",
        "Item ID": item_id,
        "Brand": identifiers.get("brandName") or "N/A",
        "Name": identifiers.get("productLabel") or "N/A",
        "Original Price": (f"${pricing['value']:.2f}" if pricing.get("value") is not None else "N/A"),
        "Clearance Price": "N/A",  # unknown in fast path; can be enriched later on click
        "Percentage Off": "N/A",
        "Store SKU Number": identifiers.get("storeSkuNumber") or "N/A",
        "Stock Information": stock_info,
        "Images": images,
        "Scanned Store": store_id,
        "MPI In Stock": total_qty,
    }
    return info

def payload_aislebay(store_sku_number, store_id):
    return {
        "operationName": "AisleBayInformationModel",
        "query": """
        query AisleBayInformationModel($storeSkuIds: [String!], $storeId: String!, $isPrimary: String!) {
          aislebay(storeSkuIds: $storeSkuIds, storeId: $storeId, isPrimary: $isPrimary) {
            storeSkus { storeSkuId aisleBayInfo { invLocDescFriendly bay aisle } }
          }
        }
        """,
        "variables": {"isPrimary": "false", "storeId": store_id, "storeSkuIds": [store_sku_number]},
    }

# ---------------------------------------------------------------------------
# Proxy Pool with health scoring
# ---------------------------------------------------------------------------
@dataclass
class Proxy:
    url: str
    score: float = 1.0
    cooldown_until: float = 0.0

    def penalize(self, dt: float = 0.1):
        self.score = max(0.1, self.score * (1.0 - dt))
        self.cooldown_until = max(self.cooldown_until, time.time() + random.uniform(0.5, 2.0))

    def reward(self, dt: float = 0.05):
        self.score = min(3.0, self.score * (1.0 + dt))
        self.cooldown_until = min(self.cooldown_until, time.time())

class ProxyPool:
    def __init__(self, proxies: List[str]):
        self._proxies = [Proxy(p) for p in proxies]

    def __len__(self):
        return len(self._proxies)

    async def pick(self) -> Optional[str]:
        if not self._proxies:
            return None
        now = time.time()
        candidates = [p for p in self._proxies if p.cooldown_until <= now]
        if not candidates:
            candidates = sorted(self._proxies, key=lambda p: p.cooldown_until)
        weights = [max(0.01, p.score) for p in candidates]
        choice = random.choices(candidates, weights=weights, k=1)[0]
        return choice.url

    async def update(self, url: Optional[str], ok: bool):
        if not url:
            return
        for p in self._proxies:
            if p.url == url:
                (p.reward() if ok else p.penalize())
                return

# ---------------------------------------------------------------------------
# HTTP client pool (supports httpx and requests)
# ---------------------------------------------------------------------------
class ClientPool:
    def __init__(self, proxy_pool: Optional[ProxyPool], max_connections: int, max_keepalive: int):
        self.proxy_pool = proxy_pool
        self.clients: Dict[str, Any] = {}
        self.max_connections = max(512, max_connections)
        if PREFER_CURL_CFFI:
            self.direct = curl_cffi_requests.AsyncSession(
                max_clients=self.max_connections, impersonate=CFFI_IMPERSONATE
            )
        elif HAVE_HTTPX:
            limits = httpx.Limits(max_connections=max(512, max_connections), max_keepalive_connections=max(64, max_keepalive))
            self.direct = httpx.AsyncClient(http2=True, timeout=httpx.Timeout(12.0), limits=limits)
        else:
            self.direct = requests.Session()
        try:
            self.direct._proxy_url = None
        except Exception:
            pass

    async def get_client(self, proxy_url: Optional[str]):
        # Direct client: prefer httpx AsyncClient if available
        if not proxy_url:
            return self.direct

        # Proxied clients: prefer httpx.AsyncClient for HTTP/2 + pooling
        cli = self.clients.get(proxy_url)
        if cli is None:
            if PREFER_CURL_CFFI:
                cli = curl_cffi_requests.AsyncSession(
                    max_clients=256,
                    impersonate=CFFI_IMPERSONATE,
                    proxies={"http": proxy_url, "https": proxy_url},
                )
                self.clients[proxy_url] = cli
            elif HAVE_HTTPX:
                limits = httpx.Limits(max_connections=256, max_keepalive_connections=128)
                try:
                    # Newer httpx: supports 'proxies' kw on AsyncClient
                    cli = httpx.AsyncClient(http2=True, timeout=httpx.Timeout(12.0), limits=limits, proxies=proxy_url)
                except TypeError:
                    # Older httpx: build an explicit transport with proxy instead
                    transport = None
                    try:
                        # Many versions support 'proxy=' on AsyncHTTPTransport and http2 flag
                        transport = httpx.AsyncHTTPTransport(http2=True, proxy=proxy_url)
                    except TypeError:
                        try:
                            # Fall back to transport without http2 kw if not supported
                            transport = httpx.AsyncHTTPTransport(proxy=proxy_url)
                        except TypeError:
                            # Last resort: no dedicated transport; will behave as direct
                            transport = None
                    cli = httpx.AsyncClient(timeout=httpx.Timeout(12.0), limits=limits, transport=transport)
                self.clients[proxy_url] = cli
            else:
                # Fallback to requests.Session only if httpx is unavailable
                try:
                    import requests as _rq
                    s = _rq.Session()
                    s.proxies.update({"http": proxy_url, "https": proxy_url})
                    self.clients[proxy_url] = s
                    cli = s
                except Exception:
                    return self.direct
            try:
                cli._proxy_url = proxy_url
            except Exception:
                pass
        return cli

    @staticmethod
    async def _close_one(client: Any) -> None:
        """
        Close one client, whichever library it came from.

        The three shapes differ: httpx.AsyncClient has an async aclose();
        requests.Session has a sync close(); curl_cffi.AsyncSession has a
        close() that is a *coroutine function*. The previous version checked
        aclose first and otherwise called close() without awaiting, which for
        curl_cffi produced an un-awaited coroutine -- a RuntimeWarning and a
        leaked connection pool on every run. Test explicitly rather than
        assuming close() is synchronous.
        """
        try:
            aclose = getattr(client, "aclose", None)
            if callable(aclose):
                await aclose()
                return
            close = getattr(client, "close", None)
            if not callable(close):
                return
            result = close()
            if inspect.isawaitable(result):
                await result
        except Exception:
            logging.debug("failed closing HTTP client", exc_info=True)

    async def close(self):
        await self._close_one(self.direct)
        for c in list(self.clients.values()):
            await self._close_one(c)
        self.clients.clear()

# ---------------------------------------------------------------------------
# Core fetchers (async with retries + jitter)
# ---------------------------------------------------------------------------
async def _post_json(
    client: Any,
    url: str,
    headers: Dict[str, str],
    json_body: Dict[str, Any],
    *,
    context: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    if _BLOCK_WATCH.tripped:
        # The gateway is refusing this transport wholesale. Issuing the request
        # anyway would spend five attempts and the backoff budget to be refused
        # again, per item, which is what kept the browser fallback minutes away.
        raise TransportRefused("transport already refused; not retrying")

    backoff = 0.5
    for attempt in range(5):
        proxy_url = getattr(client, "_proxy_url", None)
        t0 = time.monotonic()
        exchange_logged = False
        try:
            if HTTP_TRANSPORT == "curl":
                status_code, resp_headers, resp_text, stderr_text = _curl_post_json(
                    url, headers, json_body, proxy_url
                )
                elapsed_ms = (time.monotonic() - t0) * 1000.0
                _log_http_exchange(
                    method="POST",
                    url=url,
                    headers=headers,
                    json_body=json_body,
                    proxy_url=proxy_url,
                    attempt=attempt + 1,
                    status_code=status_code,
                    response_headers=resp_headers,
                    response_text=resp_text,
                    elapsed_ms=elapsed_ms,
                    error=(None if int(status_code) == 200 else f"HTTP {status_code}"),
                    extra=context,
                )
                exchange_logged = True
                _check_transport_status(status_code, resp_text or "")
                try:
                    return json.loads(resp_text) if resp_text else {}
                except Exception:
                    return {}
            if _is_cffi_session(client):
                r = await client.post(url, headers=headers, json=json_body, timeout=12)
                elapsed_ms = (time.monotonic() - t0) * 1000.0
                resp_text = r.text
                try:
                    resp_headers = dict(r.headers)
                except Exception:
                    resp_headers = {}
                status_code = int(r.status_code)
                try:
                    data = r.json() if resp_text else {}
                except Exception:
                    data = {}
                _log_http_exchange(
                    method="POST",
                    url=url,
                    headers=headers,
                    json_body=json_body,
                    proxy_url=proxy_url,
                    attempt=attempt + 1,
                    status_code=status_code,
                    response_headers=resp_headers,
                    response_text=resp_text,
                    elapsed_ms=elapsed_ms,
                    error=(None if status_code == 200 else f"HTTP {status_code}"),
                    extra=context,
                )
                exchange_logged = True
                _check_transport_status(status_code, resp_text or "")
                return data
            # If this is an httpx.AsyncClient, do a true async POST
            if 'httpx' in globals() and HAVE_HTTPX and isinstance(client, httpx.AsyncClient):
                r = await client.post(url, headers=headers, json=json_body)
                elapsed_ms = (time.monotonic() - t0) * 1000.0
                resp_text = r.text
                resp_headers = dict(r.headers)
                status_code = r.status_code
                data: Dict[str, Any]
                try:
                    data = r.json() if resp_text else {}
                except Exception:
                    data = {}
                _log_http_exchange(
                    method="POST",
                    url=url,
                    headers=headers,
                    json_body=json_body,
                    proxy_url=proxy_url,
                    attempt=attempt + 1,
                    status_code=status_code,
                    response_headers=resp_headers,
                    response_text=resp_text,
                    elapsed_ms=elapsed_ms,
                    error=(None if int(status_code) == 200 else f"HTTP {status_code}"),
                    extra=context,
                )
                exchange_logged = True
                _check_transport_status(status_code, resp_text or "")
                return data
            else:
                # Fallback: use a synchronous client (requests.Session) in a thread
                def _do():
                    resp = client.post(url, headers=headers, json=json_body, timeout=12)
                    status_code = getattr(resp, "status_code", 0)
                    text = getattr(resp, "text", "")
                    headers_out = {}
                    try:
                        headers_out = dict(getattr(resp, "headers", {}) or {})
                    except Exception:
                        headers_out = {}
                    try:
                        j = resp.json()
                    except Exception:
                        j = {}
                    return status_code, headers_out, text, j

                status_code, resp_headers, resp_text, data = await asyncio.to_thread(_do)
                elapsed_ms = (time.monotonic() - t0) * 1000.0
                _log_http_exchange(
                    method="POST",
                    url=url,
                    headers=headers,
                    json_body=json_body,
                    proxy_url=proxy_url,
                    attempt=attempt + 1,
                    status_code=status_code,
                    response_headers=resp_headers,
                    response_text=resp_text,
                    elapsed_ms=elapsed_ms,
                    error=(None if int(status_code or 0) == 200 else f"HTTP {status_code}"),
                    extra=context,
                )
                exchange_logged = True
                _check_transport_status(status_code, resp_text or "")
                return data
        except (EnrichmentBlockedError, TransportRefused):
            # A refusal is not a transient failure. Retrying it spends the
            # backoff budget to be refused again -- exactly the delay that kept
            # the browser fallback five minutes out of reach.
            raise
        except Exception as e:
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            if not exchange_logged:
                _log_http_exchange(
                    method="POST",
                    url=url,
                    headers=headers,
                    json_body=json_body,
                    proxy_url=proxy_url,
                    attempt=attempt + 1,
                    status_code=None,
                    response_headers=None,
                    response_text=None,
                    elapsed_ms=elapsed_ms,
                    error=f"{type(e).__name__}: {e}",
                    extra=context,
                )
            if attempt == 4:
                raise
            await asyncio.sleep(backoff + random.random() * 0.5)
            backoff = min(4.0, backoff * 2)
    return {}

# ---------------------------------------------------------------------------
# Simple GET helper for cookie/session seeding
# ---------------------------------------------------------------------------
async def _get_url(client: Any, url: str, headers: Dict[str, str], *, context: Optional[Dict[str, Any]] = None):
    proxy_url = getattr(client, "_proxy_url", None)
    t0 = time.monotonic()
    try:
        if _is_cffi_session(client):
            r = await client.get(url, headers=headers, timeout=8)
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            try:
                resp_headers = dict(r.headers)
            except Exception:
                resp_headers = {}
            _log_http_exchange(
                method="GET",
                url=url,
                headers=headers,
                json_body=None,
                proxy_url=proxy_url,
                attempt=1,
                status_code=r.status_code,
                response_headers=resp_headers,
                response_text=r.text,
                elapsed_ms=elapsed_ms,
                extra=context,
            )
            return r.status_code
        if 'httpx' in globals() and HAVE_HTTPX and isinstance(client, httpx.AsyncClient):
            r = await client.get(url, headers=headers)
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            _log_http_exchange(
                method="GET",
                url=url,
                headers=headers,
                json_body=None,
                proxy_url=proxy_url,
                attempt=1,
                status_code=r.status_code,
                response_headers=dict(r.headers),
                response_text=r.text,
                elapsed_ms=elapsed_ms,
                extra=context,
            )
            return r.status_code
        else:
            def _do():
                resp = client.get(url, headers=headers, timeout=8)
                status_code = getattr(resp, "status_code", None)
                text = getattr(resp, "text", "")
                headers_out = {}
                try:
                    headers_out = dict(getattr(resp, "headers", {}) or {})
                except Exception:
                    headers_out = {}
                return status_code, headers_out, text
            status_code, resp_headers, resp_text = await asyncio.to_thread(_do)
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            _log_http_exchange(
                method="GET",
                url=url,
                headers=headers,
                json_body=None,
                proxy_url=proxy_url,
                attempt=1,
                status_code=status_code,
                response_headers=resp_headers,
                response_text=resp_text,
                elapsed_ms=elapsed_ms,
                extra=context,
            )
            return status_code
    except Exception as e:
        elapsed_ms = (time.monotonic() - t0) * 1000.0
        _log_http_exchange(
            method="GET",
            url=url,
            headers=headers,
            json_body=None,
            proxy_url=proxy_url,
            attempt=1,
            status_code=None,
            response_headers=None,
            response_text=None,
            elapsed_ms=elapsed_ms,
            error=f"{type(e).__name__}: {e}",
            extra=context,
        )
        return None

def _fallback_qty_from_fulfillment(prod: Dict[str, Any]) -> int:
    stock_info = prod.get("Stock Information") or []
    qty = 0
    any_in_stock = False
    for row in stock_info:
        q = row.get("Quantity")
        try:
            qty += int(q)
        except Exception:
            pass
        if str(row.get("In Stock")).lower() in ("true", "1", "yes"):
            any_in_stock = True
    return qty if qty > 0 else (1 if any_in_stock else 0)

async def fetch_clearance(
    details: Tuple[str, str, str, List[str]],
    client_pool: ClientPool,
    proxy_pool: Optional[ProxyPool],
    ndjson_log: Optional[Path],
) -> Optional[Dict[str, Any]]:
    item_id, store_id, zip_code, near_by = details
    headers = build_product_headers(item_id)
    proxy_url = await proxy_pool.pick() if proxy_pool else None
    client = await client_pool.get_client(proxy_url)
    ok = True
    try:
        data = await _post_json(
            client,
            PENNY_URL,
            headers,
            payload_clearance(item_id, store_id, zip_code, near_by),
            context={"itemId": item_id, "storeId": store_id, "zipCode": zip_code, "type": "clearance"},
        )
    except Exception as _e:
        ok = False
        # Retry once without proxy if the proxied attempt failed
        if proxy_pool and proxy_url:
            try:
                client2 = await client_pool.get_client(None)
                data = await _post_json(
                    client2,
                    PENNY_URL,
                    headers,
                    payload_clearance(item_id, store_id, zip_code, near_by),
                    context={"itemId": item_id, "storeId": store_id, "zipCode": zip_code, "type": "clearance", "retry": "direct"},
                )
                ok = True
                proxy_url = None  # so we don't penalize a good direct retry
            except Exception:
                raise
        else:
            raise

    product = safe_get(data, ["data", "product"], {}) or {}
    if not product:
        return None
    identifiers = safe_get(product, ["identifiers"], {}) or {}
    pricing = safe_get(product, ["pricing"], {}) or {}
    clearance = safe_get(pricing, ["clearance"], {}) or {}
    fulfillment = safe_get(product, ["fulfillment"], {}) or {}
    media = safe_get(product, ["media", "images"], []) or []

    images = []
    for img in media:
        u = img.get("url", "")
        if "<SIZE>" in u:
            u = u.replace("<SIZE>", "400")
        if u:
            images.append(u)

    stock_info = []
    for opt in (fulfillment.get("fulfillmentOptions") or []):
        for svc in (opt.get("services") or []):
            for loc in (svc.get("locations") or []):
                stock_info.append({
                    "Fulfillment Type": opt.get("type", "N/A"),
                    "Location ID": loc.get("locationId", "N/A"),
                    "In Stock": safe_get(loc, ["inventory", "isInStock"], "N/A"),
                    "Quantity": safe_get(loc, ["inventory", "quantity"], "N/A"),
                })

    info = {
        "Type": "clearance",
        "Item ID": product.get("itemId", "N/A"),
        "Brand": identifiers.get("brandName", "N/A"),
        "Name": identifiers.get("productLabel", "N/A"),
        "Original Price": (f"${pricing['value']:.2f}" if pricing.get("value") is not None else "N/A"),
        "Clearance Price": (f"${clearance.get('value', 0):.2f}" if clearance.get("value") is not None else "N/A"),
        "Percentage Off": (f"{clearance.get('percentageOff', 0)}%" if clearance.get("percentageOff") is not None else "N/A"),
        "Store SKU Number": identifiers.get("storeSkuNumber", "N/A"),
        "Stock Information": stock_info,
        "Images": images,
    }
    if ndjson_log:
        with open(ndjson_log, "a") as _f:
            _f.write(json.dumps(info) + "\n")
    if proxy_pool and proxy_url:
        await proxy_pool.update(proxy_url, ok)
    return info

async def fetch_penny(
    details: Tuple[str, str, str, List[str]],
    client_pool: ClientPool,
    proxy_pool: Optional[ProxyPool],
    ndjson_log: Optional[Path],
) -> Optional[Dict[str, Any]]:
    item_id, store_id, zip_code, near_by = details
    headers = build_penny_headers(item_id)
    proxy_url = await proxy_pool.pick() if proxy_pool else None
    client = await client_pool.get_client(proxy_url)
    ok = True
    try:
        data = await _post_json(
            client,
            PENNY_URL,
            headers,
            payload_penny(item_id, store_id, zip_code, near_by),
            context={"itemId": item_id, "storeId": store_id, "zipCode": zip_code, "type": "penny"},
        )
    except Exception as _e:
        ok = False
        # Retry once without proxy if the proxied attempt failed
        if proxy_pool and proxy_url:
            try:
                client2 = await client_pool.get_client(None)
                data = await _post_json(
                    client2,
                    PENNY_URL,
                    headers,
                    payload_penny(item_id, store_id, zip_code, near_by),
                    context={"itemId": item_id, "storeId": store_id, "zipCode": zip_code, "type": "penny", "retry": "direct"},
                )
                ok = True
                proxy_url = None  # so we don't penalize a good direct retry
            except Exception:
                raise
        else:
            raise

    product = safe_get(data, ["data", "product"], {}) or {}
    if not product:
        return None
    identifiers = safe_get(product, ["identifiers"], {}) or {}
    pricing = safe_get(product, ["pricing"], {}) or {}
    clearance_obj = pricing.get("clearance")
    fulfillment = safe_get(product, ["fulfillment"], {}) or {}
    anchor_type = fulfillment.get("anchorStoreStatusType", "")
    media = safe_get(product, ["media", "images"], []) or []

    images = []
    for img in media:
        u = img.get("url", "")
        if "<SIZE>" in u:
            u = u.replace("<SIZE>", "400")
        if u:
            images.append(u)

    stock_info = []
    for opt in (fulfillment.get("fulfillmentOptions") or []):
        for svc in (opt.get("services") or []):
            for loc in (svc.get("locations") or []):
                stock_info.append({
                    "Fulfillment Type": opt.get("type", "N/A"),
                    "Location ID": loc.get("locationId", "N/A"),
                    "In Stock": safe_get(loc, ["inventory", "isInStock"], "N/A"),
                    "Quantity": safe_get(loc, ["inventory", "quantity"], "N/A"),
                })

    is_penny = (anchor_type == "CLEARANCE" and clearance_obj is None)
    pct_off = clearance_obj.get("percentageOff") if isinstance(clearance_obj, dict) else None

    info = {
        "Type": "penny",
        "Item ID": product.get("itemId", "N/A"),
        "Brand": identifiers.get("brandName", "N/A"),
        "Name": identifiers.get("productLabel", "N/A"),
        "Original Price": (f"${pricing['value']:.2f}" if pricing.get("value") is not None else "N/A"),
        "Clearance Price": "Potential Penny" if is_penny else "N/A",
        "anchorStoreStatusType": anchor_type,
        "Percentage Off": (f"{pct_off}%" if (pct_off and not is_penny) else "N/A"),
        "Store SKU Number": identifiers.get("storeSkuNumber", "N/A"),
        "Stock Information": stock_info,
        "Images": images,
    }
    if ndjson_log:
        with open(ndjson_log, "a") as _f:
            _f.write(json.dumps(info) + "\n")
    if proxy_pool and proxy_url:
        await proxy_pool.update(proxy_url, ok)
    return info

async def fetch_aislebay(
    store_sku: str,
    store_id: str,
    client_pool: ClientPool,
    proxy_pool: Optional[ProxyPool],
) -> Dict[str, Any]:
    if not store_sku or store_sku == "N/A":
        return {}
    proxy_url = await proxy_pool.pick() if proxy_pool else None
    client = await client_pool.get_client(proxy_url)
    ok = True
    try:
        data = await _post_json(
            client,
            AISLEBAY_URL,
            build_aislebay_headers(),
            payload_aislebay(store_sku, store_id),
            context={"storeId": store_id, "storeSku": store_sku, "type": "aislebay"},
        )
    except Exception as _e:
        ok = False
        # Retry once without proxy if the proxied attempt failed
        if proxy_pool and proxy_url:
            try:
                client2 = await client_pool.get_client(None)
                data = await _post_json(
                    client2,
                    AISLEBAY_URL,
                    build_aislebay_headers(),
                    payload_aislebay(store_sku, store_id),
                    context={"storeId": store_id, "storeSku": store_sku, "type": "aislebay", "retry": "direct"},
                )
                ok = True
                proxy_url = None
            except Exception:
                raise
        else:
            raise
    store_skus = safe_get(data, ["data", "aislebay", "storeSkus"], []) or []
    if store_skus and "aisleBayInfo" in store_skus[0]:
        info = store_skus[0]["aisleBayInfo"]
        result = {
            "Aisle": info.get("aisle", "N/A"),
            "Bay": info.get("bay", "N/A"),
            "Location Description": info.get("invLocDescFriendly", "N/A"),
        }
    else:
        result = {}
    if proxy_pool and proxy_url:
        await proxy_pool.update(proxy_url, ok)
    return result

async def fetch_mpi_merge(store_id: str, products: List[Dict[str, Any]], client_pool: ClientPool, proxy_pool: Optional[ProxyPool]):
    if SKIP_MPI:
        return
    item_ids = [p.get("Item ID") for p in products if p.get("Item ID")]
    if not item_ids:
        return

    async def one_chunk(ids: List[str]):
        payload = {
            "operationName": "mediaPriceInventory",
            "variables": {
                "excludeInventory": False,
                "isBrandPricingPolicyCompliant": False,
                "itemIds": ids,
                "storeId": store_id,
            },
            "query": """query mediaPriceInventory($excludeInventory: Boolean = false, $isBrandPricingPolicyCompliant: Boolean!, $itemIds: [String!]!, $storeId: String!) { mediaPriceInventory(itemIds: $itemIds storeId: $storeId isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant) { productDetailsList { itemId pricing(isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant) { value } storeInventory @skip(if: $excludeInventory) { enableItem totalQuantity } } } }""",
        }
        proxy_url = await proxy_pool.pick() if proxy_pool else None
        client = await client_pool.get_client(proxy_url)
        ok = True
        try:
            data = await _post_json(
                client,
                MPI_URL,
                build_mpi_headers(item_id=(ids[0] if ids else None)),
                payload,
                context={"storeId": store_id, "type": "mpi_merge", "chunkSize": len(ids)},
            )
            plist = safe_get(data, ["data", "mediaPriceInventory", "productDetailsList"], []) or []
            out = {}
            for prod in plist:
                itm = prod.get("itemId")
                total_qty = safe_get(prod, ["storeInventory", "totalQuantity"], 0) or 0
                mpi_price = safe_get(prod, ["pricing", "value"], None)
                out[itm] = {"total_qty": total_qty, "mpi_price": mpi_price}
            return out
        except Exception:
            ok = False
            raise
        finally:
            if proxy_pool and proxy_url:
                await proxy_pool.update(proxy_url, ok)

    tasks = []
    for i in range(0, len(item_ids), MPI_CHUNK):
        tasks.append(asyncio.create_task(one_chunk(item_ids[i : i + MPI_CHUNK])))
    chunks = await asyncio.gather(*tasks, return_exceptions=True)

    merged: Dict[str, Dict[str, Any]] = {}
    for ch in chunks:
        if isinstance(ch, dict):
            merged.update(ch)

    for prod in products:
        itm = prod.get("Item ID")
        mpi_info = merged.get(itm) or {"total_qty": 0, "mpi_price": None}
        total_qty = mpi_info.get("total_qty") or 0
        if total_qty <= 0:
            fb = _fallback_qty_from_fulfillment(prod)
            if fb > 0:
                total_qty = fb
        prod["MPI In Stock"] = total_qty
        if mpi_info.get("mpi_price") is not None:
            try:
                current = prod.get("Original Price")
                current_val = float(current.replace("$", "")) if current and current != "N/A" else None
                mpi_price = float(mpi_info["mpi_price"])
                if current_val is None or abs(mpi_price - current_val) > 0.01:
                    prod["Original Price"] = f"${mpi_price:.2f}"
            except Exception:
                pass

# ---------------------------------------------------------------------------
# Orchestrators
# ---------------------------------------------------------------------------
async def process_item(
    item_id: str,
    item_type: str,
    store_id: str,
    zip_code: str,
    near_by: List[str],
    ndjson_log: Optional[Path],
    client_pool: ClientPool,
    proxy_pool: Optional[ProxyPool],
) -> Optional[Dict[str, Any]]:
    try:
        if item_type == "penny":
            info = await fetch_penny((item_id, store_id, zip_code, near_by), client_pool, proxy_pool, ndjson_log)
            if info and info.get("Percentage Off", "N/A") != "N/A":
                info = await fetch_clearance((item_id, store_id, zip_code, near_by), client_pool, proxy_pool, ndjson_log)
        elif item_type == "clearance":
            info = await fetch_clearance((item_id, store_id, zip_code, near_by), client_pool, proxy_pool, ndjson_log)
        else:
            logging.warning(f"Unknown item type: {item_type}")
            return None

        if not info:
            return None

        sku = info.get("Store SKU Number", "N/A")
        if not SKIP_AISLEBAY and sku and sku != "N/A":
            info["AisleBay"] = await fetch_aislebay(sku, store_id, client_pool, proxy_pool)
        else:
            info["AisleBay"] = {}
        info["Scanned Store"] = store_id
        return info
    except EnrichmentBlockedError:
        # The transport is gone, not this one item. Swallowing it here would
        # turn a blocked run back into hundreds of quietly unresolved items.
        raise
    except Exception as e:
        logging.warning(f"process_item failed for item {item_id} type {item_type} store {store_id}: {e}")
        if DEBUG_MODE:
            logging.exception("trace:")
        return None

async def run_store(
    store_id: str,
    items: List[Tuple[str, str]],
    zip_code: str,
    near_by: List[str],
    keep_zero: bool,
    ndjson_log: Optional[Path],
    client_pool: ClientPool,
    proxy_pool: Optional[ProxyPool],
    max_workers: int,
    user_id: str,
):
    sem = asyncio.Semaphore(max(10, max_workers))

    async def sem_task(iid, itype):
        async with sem:
            return await process_item(iid, itype, store_id, zip_code, near_by, ndjson_log, client_pool, proxy_pool)

    tasks = [asyncio.create_task(sem_task(iid, itype)) for (iid, itype) in items]
    results: List[Dict[str, Any]] = []

    for coro in asyncio.as_completed(tasks):
        res = await coro
        if res:
            results.append(res)
        if _BLOCK_WATCH.tripped:
            # Nothing further will be answered, so the only thing left to spend
            # is time the browser fallback could be using.
            logging.error(
                "Enrichment transport refused after %d item(s); abandoning the "
                "remaining %d and falling back.",
                len(results), max(0, len(tasks) - len(results)),
            )
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            break

    # These items came from clearance signals, so each one demonstrably existed
    # minutes ago. Resolving none of them means the requests were refused, not
    # that the store emptied -- and writing that out as "[]" is indistinguishable
    # from a real answer to everything downstream, including the result cache,
    # which would then serve the emptiness for hours.
    attempted = len(items)
    coverage = (len(results) / attempted) if attempted else 1.0
    if attempted and coverage < ENRICH_MIN_COVERAGE:
        logging.error(
            "Enrichment resolved only %d of %d clearance item(s) for store %s (%.0f%%). "
            "Refusing to write that out as the store's contents.",
            len(results), attempted, store_id, 100 * coverage,
        )
        raise EnrichmentBlockedError(
            f"enrichment resolved {len(results)}/{attempted} items for store {store_id}"
        )

    await fetch_mpi_merge(store_id, results, client_pool, proxy_pool)

    filtered: List[Dict[str, Any]] = []
    for p in results:
        if not keep_zero and p.get("MPI In Stock", 0) == 0:
            continue
        if p["Type"] == "clearance":
            if (p.get("Clearance Price") in [None, "N/A"]) and (p.get("Percentage Off") in [None, "N/A"]):
                continue
        filtered.append(p)

    def sort_key(p):
        if p["Type"] == "penny":
            return (0, 0)
        return (1, -parse_percentage_off(p.get("Percentage Off", "0%")))

    filtered.sort(key=sort_key)

    out_name = f"all_products_{user_id}_{store_id}.json"
    with open(out_name, "w") as f:
        json.dump(filtered, f, indent=4)
    logging.info(f"Saved {len(filtered)} items for store {store_id} to '{out_name}'.")


# ---------------------------------------------------------------------------
# Browser Mode - Uses nodriver to bypass Akamai bot detection
# ---------------------------------------------------------------------------

# GraphQL query for product details (productClientOnlyProduct) - simplified
BROWSER_PRODUCT_QUERY = """
query productClientOnlyProduct(
  $itemId: String!,
  $storeId: String,
  $zipCode: String
) {
  product(itemId: $itemId) {
    itemId
    identifiers {
      canonicalUrl
      brandName
      productLabel
      storeSkuNumber
    }
    pricing(storeId: $storeId) {
      value
      original
      clearance {
        value
        dollarOff
        percentageOff
      }
    }
    fulfillment(storeId: $storeId, zipCode: $zipCode) {
      anchorStoreStatusType
      fulfillmentOptions {
        type
        services {
          type
          locations {
            locationId
            inventory {
              quantity
              isInStock
            }
          }
        }
      }
    }
    media {
      images {
        url
      }
    }
  }
}
""".strip()

# GraphQL query for aisle/bay info
BROWSER_AISLEBAY_QUERY = """
query AisleBayInformationModel($storeSkuIds: [String!], $storeId: String!, $isPrimary: String!) {
  aislebay(storeSkuIds: $storeSkuIds, storeId: $storeId, isPrimary: $isPrimary) {
    storeSkus { storeSkuId aisleBayInfo { invLocDescFriendly bay aisle } }
  }
}
""".strip()


def _in_container() -> bool:
    """Docker sets this marker; it is the cheapest reliable signal."""
    return os.path.exists("/.dockerenv") or os.getenv("HD_IN_CONTAINER", "") == "1"


def _nodriver_config(nd):
    """
    Build a nodriver Config that can actually start here.

    Mirrors stockcheck._nodriver_config deliberately -- the two modules drive
    the same browser against the same gateway, and letting their launch
    settings drift is how one of them silently stops working.
    """
    kwargs = {}
    if _in_container() or os.getenv("BROWSER_NO_SANDBOX", "").strip() == "1":
        kwargs["sandbox"] = False
    if _in_container() and not os.getenv("DISPLAY", "").strip():
        logging.warning(
            "[browser] no DISPLAY in this container; falling back to headless, "
            "which is markedly easier for the gateway to detect."
        )
        kwargs["headless"] = True
    return nd.Config(**kwargs)


def _add_resource_saving_args(config):
    """
    Add Chrome arguments to reduce memory and CPU usage for browser automation.

    IMPORTANT: Most resource-saving args trigger Akamai bot detection (206 GenericError).
    Tested problematic args:
    - --disable-gpu: causes "Failed to fetch" errors
    - --disable-extensions: causes 206 (Akamai checks for extensions)
    - --disable-translate: causes 206
    - --disable-sync: causes 206
    - --disable-default-apps: causes 206
    - --blink-settings=imagesEnabled=false: likely causes 206
    - --renderer-process-limit=1: likely causes 206
    - --single-process: likely causes 206

    Only these minimal args are safe for Home Depot's Akamai protection:
    """
    # --no-sandbox is NOT here even though a container needs it: nodriver
    # rejects it from add_argument and the except-pass below hid the rejection,
    # so the flag never reached Chrome and every containerised enrichment died
    # with "Failed to connect to browser". It is set on the Config instead --
    # see _nodriver_config. stockcheck.py had the identical bug.
    resource_args = [
        "--disable-dev-shm-usage",
    ]

    for arg in resource_args:
        try:
            config.add_argument(arg)
        except Exception:
            pass  # Skip args that aren't supported by this config type

    return config


def _start_local_proxy_forwarder(upstream_proxy: str, local_port: int = 0) -> Tuple[int, Any]:
    """
    Start a local proxy server that forwards requests to an authenticated upstream proxy.
    """
    script_dir = os.path.dirname(os.path.abspath(__file__))
    forwarder_script = os.path.join(script_dir, "local_proxy_forwarder.py")

    if not os.path.exists(forwarder_script):
        raise RuntimeError(f"local_proxy_forwarder.py not found at {forwarder_script}")

    cmd = [
        sys.executable, forwarder_script,
        "--port", str(local_port),
        "--upstream", upstream_proxy,
    ]

    process = subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )

    actual_port = local_port
    try:
        ready = select.select([process.stderr], [], [], 5.0)
        if ready[0]:
            line = process.stderr.readline().decode().strip()
            if line.startswith("READY:"):
                actual_port = int(line.split(":")[1])
    except Exception:
        pass

    if actual_port <= 0:
        _stop_process(process)
        raise RuntimeError("local_proxy_forwarder failed to report a listening port")

    return actual_port, process


def _close_process_streams(process: subprocess.Popen) -> None:
    for stream_name in ("stdout", "stderr", "stdin"):
        try:
            stream = getattr(process, stream_name, None)
            if stream:
                stream.close()
        except Exception:
            pass


def _stop_process(process: subprocess.Popen) -> None:
    try:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except Exception:
                process.kill()
                process.wait(timeout=2)
    except Exception:
        pass
    finally:
        _close_process_streams(process)


class LocalProxyManager:
    """Manages local proxy forwarders for authenticated upstream proxies."""

    def __init__(self):
        self.proxies: Dict[str, Tuple[int, Any]] = {}
        self._lock = threading.Lock()

    def get_local_proxy(self, upstream_proxy: str) -> str:
        stale_process = None
        with self._lock:
            existing = self.proxies.get(upstream_proxy)
            if existing is not None:
                local_port, process = existing
                if process.poll() is None:
                    return f"http://127.0.0.1:{local_port}"
                del self.proxies[upstream_proxy]
                stale_process = process
        if stale_process is not None:
            _stop_process(stale_process)

        # Start outside lock so different proxies can initialize in parallel.
        local_port, process = _start_local_proxy_forwarder(upstream_proxy)

        with self._lock:
            existing = self.proxies.get(upstream_proxy)
            if existing is not None and existing[1].poll() is None:
                _stop_process(process)
                return f"http://127.0.0.1:{existing[0]}"
            if existing is not None:
                _stop_process(existing[1])
            self.proxies[upstream_proxy] = (local_port, process)
            return f"http://127.0.0.1:{local_port}"

    def cleanup(self):
        with self._lock:
            for _upstream, (_port, process) in self.proxies.items():
                _stop_process(process)
            self.proxies.clear()


_browser_proxy_manager: Optional[LocalProxyManager] = None


def _get_browser_proxy_manager() -> LocalProxyManager:
    global _browser_proxy_manager
    if _browser_proxy_manager is None:
        _browser_proxy_manager = LocalProxyManager()
    return _browser_proxy_manager


def _check_nodriver_available() -> bool:
    try:
        import nodriver  # noqa: F401  -- availability probe, not a use
        return True
    except ImportError:
        return False


async def _browser_make_batch_request(tab, items: List[Dict], store_id: str, zip_code: str,
                                       debug_callback=None) -> List[Dict]:
    """
    Make batch product requests using browser's fetch API.
    items: List of dicts with 'itemId' and 'type' keys
    """
    payloads = []
    for item in items:
        item_id = item.get("itemId")
        item_type = item.get("type", "clearance")
        payloads.append({
            "itemId": item_id,
            "itemType": item_type,
            "payload": {
                "operationName": "productClientOnlyProduct",
                "variables": {
                    "itemId": str(item_id),
                    "storeId": str(store_id),
                    "zipCode": str(zip_code),
                },
                "query": BROWSER_PRODUCT_QUERY,
            }
        })

    if debug_callback:
        debug_callback(f"[browser] BATCH REQUEST: {len(payloads)} items")

    js_code = f"""
    (async () => {{
        const payloads = {json.dumps(payloads)};
        const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

        const fetchProduct = async (item, index) => {{
            const requestBody = JSON.stringify(item.payload);

            try {{
                const response = await fetch('https://www.homedepot.com/federation-gateway/graphql?opname=productClientOnlyProduct', {{
                    method: 'POST',
                    headers: {{
                        'accept': '*/*',
                        'content-type': 'application/json',
                        'x-experience-name': 'b2b-pip-desktop',
                    }},
                    body: requestBody,
                    credentials: 'include'
                }});

                const responseText = await response.text();
                let data;
                try {{
                    data = JSON.parse(responseText);
                }} catch (e) {{
                    data = {{ parseError: e.toString(), rawText: responseText.substring(0, 500) }};
                }}

                return {{
                    itemId: item.itemId,
                    itemType: item.itemType,
                    status: response.status,
                    ok: response.ok,
                    data: data
                }};
            }} catch (error) {{
                return {{
                    itemId: item.itemId,
                    itemType: item.itemType,
                    status: 0,
                    ok: false,
                    error: error.toString()
                }};
            }}
        }};

        // Send in mini-batches with delay
        const MINI_BATCH_SIZE = 5;
        const MINI_BATCH_DELAY_MS = 500;
        const results = [];

        for (let i = 0; i < payloads.length; i += MINI_BATCH_SIZE) {{
            const batch = payloads.slice(i, i + MINI_BATCH_SIZE);
            const batchPromises = batch.map((item, idx) => fetchProduct(item, i + idx));
            const batchResults = await Promise.all(batchPromises);
            results.push(...batchResults);

            if (i + MINI_BATCH_SIZE < payloads.length) {{
                await delay(MINI_BATCH_DELAY_MS);
            }}
        }}
        return results;
    }})();
    """

    result_obj = await tab.evaluate(js_code, await_promise=True, return_by_value=True)

    if debug_callback:
        debug_callback(f"[browser] RAW RESULT type={type(result_obj).__name__}")
        if hasattr(result_obj, '__dict__'):
            debug_callback(f"[browser] RAW RESULT attrs={list(result_obj.__dict__.keys())}")
        if hasattr(result_obj, 'deep_serialized_value'):
            dsv = result_obj.deep_serialized_value
            debug_callback(f"[browser] deep_serialized_value type={type(dsv).__name__}")
            if hasattr(dsv, 'value'):
                debug_callback(f"[browser] dsv.value type={type(dsv.value).__name__}")

    # Extract data from nodriver's format
    results = _extract_browser_result(result_obj, debug_callback)

    if debug_callback:
        debug_callback(f"[browser] EXTRACTED RESULTS count={len(results) if results else 0}")
        if results and len(results) > 0:
            first = results[0]
            debug_callback(f"[browser] FIRST RESULT keys={list(first.keys()) if isinstance(first, dict) else 'not a dict'}")
            if isinstance(first, dict):
                debug_callback(f"[browser] FIRST RESULT ok={first.get('ok')}, status={first.get('status')}")
                if first.get('data'):
                    data = first.get('data')
                    debug_callback(f"[browser] FIRST DATA keys={list(data.keys()) if isinstance(data, dict) else type(data).__name__}")
                    # Log error if present
                    if data.get('error'):
                        debug_callback(f"[browser] FIRST DATA error={json.dumps(data.get('error'))[:500]}")
                    if data.get('errors'):
                        debug_callback(f"[browser] FIRST DATA errors={json.dumps(data.get('errors'))[:500]}")
                    # Log product data for debugging
                    product = safe_get(data, ["data", "product"], {})
                    if product:
                        debug_callback(f"[browser] PRODUCT keys={list(product.keys()) if isinstance(product, dict) else type(product).__name__}")
                        pricing = safe_get(product, ["pricing"], {})
                        debug_callback(f"[browser] PRICING={json.dumps(pricing)[:500] if pricing else 'None'}")
                        fulfillment = safe_get(product, ["fulfillment"], {})
                        debug_callback(f"[browser] FULFILLMENT={json.dumps(fulfillment)[:500] if fulfillment else 'None'}")

    return results if results else []


async def _browser_fetch_aislebay_batch(tab, skus_and_store: List[Tuple[str, str]],
                                         debug_callback=None) -> Dict[str, Dict]:
    """
    Fetch aisle/bay info for multiple SKUs using browser.
    Returns dict mapping storeSku -> {Aisle, Bay, Location Description}
    """
    if not skus_and_store:
        return {}

    # Group by store
    by_store: Dict[str, List[str]] = {}
    for sku, store_id in skus_and_store:
        if sku and sku != "N/A":
            by_store.setdefault(store_id, []).append(sku)

    payloads = []
    for store_id, skus in by_store.items():
        payloads.append({
            "storeId": store_id,
            "skus": skus,
            "payload": {
                "operationName": "AisleBayInformationModel",
                "variables": {
                    "isPrimary": "false",
                    "storeId": store_id,
                    "storeSkuIds": skus
                },
                "query": BROWSER_AISLEBAY_QUERY,
            }
        })

    if not payloads:
        return {}

    js_code = f"""
    (async () => {{
        const payloads = {json.dumps(payloads)};

        const fetchAisleBay = async (item) => {{
            const requestBody = JSON.stringify(item.payload);

            try {{
                const response = await fetch('https://www.homedepot.com/federation-gateway/graphql?opname=aislebay', {{
                    method: 'POST',
                    headers: {{
                        'accept': '*/*',
                        'content-type': 'application/json',
                        'x-experience-name': 'b2b-pip-desktop',
                    }},
                    body: requestBody,
                    credentials: 'include'
                }});

                const responseText = await response.text();
                let data;
                try {{
                    data = JSON.parse(responseText);
                }} catch (e) {{
                    data = {{}};
                }}

                return {{
                    storeId: item.storeId,
                    skus: item.skus,
                    ok: response.ok,
                    data: data
                }};
            }} catch (error) {{
                return {{
                    storeId: item.storeId,
                    skus: item.skus,
                    ok: false,
                    error: error.toString()
                }};
            }}
        }};

        const results = await Promise.all(payloads.map(fetchAisleBay));
        return results;
    }})();
    """

    result_obj = await tab.evaluate(js_code, await_promise=True, return_by_value=True)
    results = _extract_browser_result(result_obj)

    # Build mapping
    aislebay_map: Dict[str, Dict] = {}
    for res in (results or []):
        if not res.get("ok"):
            continue
        data = res.get("data", {})
        store_skus = safe_get(data, ["data", "aislebay", "storeSkus"], []) or []
        for sku_info in store_skus:
            sku_id = sku_info.get("storeSkuId")
            ab_info = sku_info.get("aisleBayInfo") or {}
            if sku_id:
                aislebay_map[sku_id] = {
                    "Aisle": ab_info.get("aisle", "N/A"),
                    "Bay": ab_info.get("bay", "N/A"),
                    "Location Description": ab_info.get("invLocDescFriendly", "N/A"),
                }

    return aislebay_map


# MPI GraphQL query for stock data
BROWSER_MPI_QUERY = """
query mediaPriceInventory($excludeInventory: Boolean = false, $isBrandPricingPolicyCompliant: Boolean!, $itemIds: [String!]!, $storeId: String!) {
  mediaPriceInventory(itemIds: $itemIds, storeId: $storeId, isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant) {
    productDetailsList {
      itemId
      pricing(isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant) {
        value
      }
      storeInventory @skip(if: $excludeInventory) {
        enableItem
        totalQuantity
      }
    }
  }
}
""".strip()


async def _browser_fetch_mpi_batch(tab, item_ids: List[str], store_id: str,
                                    chunk_size: int = 25, debug_callback=None) -> Dict[str, Dict]:
    """
    Fetch MPI (mediaPriceInventory) data for items using browser.
    Returns dict mapping itemId -> {total_qty, mpi_price}
    """
    if not item_ids:
        return {}

    # Split into chunks
    chunks = []
    for i in range(0, len(item_ids), chunk_size):
        chunks.append(item_ids[i:i + chunk_size])

    payloads = []
    for chunk in chunks:
        payloads.append({
            "itemIds": chunk,
            "payload": {
                "operationName": "mediaPriceInventory",
                "variables": {
                    "excludeInventory": False,
                    "isBrandPricingPolicyCompliant": False,
                    "itemIds": chunk,
                    "storeId": str(store_id),
                },
                "query": BROWSER_MPI_QUERY,
            }
        })

    if debug_callback:
        debug_callback(f"[browser] MPI REQUEST: {len(item_ids)} items in {len(chunks)} chunks")

    js_code = f"""
    (async () => {{
        const payloads = {json.dumps(payloads)};
        const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

        const fetchMPI = async (item, index) => {{
            const requestBody = JSON.stringify(item.payload);

            try {{
                const response = await fetch('https://www.homedepot.com/federation-gateway/graphql?opname=mediaPriceInventory', {{
                    method: 'POST',
                    headers: {{
                        'accept': '*/*',
                        'content-type': 'application/json',
                        'x-experience-name': 'general-merchandise',
                    }},
                    body: requestBody,
                    credentials: 'include'
                }});

                const responseText = await response.text();
                let data;
                try {{
                    data = JSON.parse(responseText);
                }} catch (e) {{
                    data = {{}};
                }}

                return {{
                    itemIds: item.itemIds,
                    ok: response.ok,
                    status: response.status,
                    data: data
                }};
            }} catch (error) {{
                return {{
                    itemIds: item.itemIds,
                    ok: false,
                    error: error.toString()
                }};
            }}
        }};

        // Send chunks with delay between them
        const results = [];
        for (let i = 0; i < payloads.length; i++) {{
            const result = await fetchMPI(payloads[i], i);
            results.push(result);
            if (i < payloads.length - 1) {{
                await delay(300);
            }}
        }}
        return results;
    }})();
    """

    result_obj = await tab.evaluate(js_code, await_promise=True, return_by_value=True)
    results = _extract_browser_result(result_obj, debug_callback)

    # Build mapping
    mpi_map: Dict[str, Dict] = {}
    for res in (results or []):
        res = _convert_nodriver_format(res)
        if not isinstance(res, dict) or not res.get("ok"):
            continue
        data = res.get("data", {})
        product_list = safe_get(data, ["data", "mediaPriceInventory", "productDetailsList"], []) or []
        for prod in product_list:
            if not isinstance(prod, dict):
                continue
            item_id = prod.get("itemId")
            if not item_id:
                continue
            total_qty = safe_get(prod, ["storeInventory", "totalQuantity"], 0) or 0
            mpi_price = safe_get(prod, ["pricing", "value"], None)
            mpi_map[str(item_id)] = {"total_qty": total_qty, "mpi_price": mpi_price}

    if debug_callback:
        debug_callback(f"[browser] MPI RESULT: got stock for {len(mpi_map)} items")

    return mpi_map


def _extract_browser_result(result_obj, debug_callback=None) -> Optional[List]:
    """Extract actual data from nodriver's result format."""

    def _extract_deep_value(obj, depth=0):
        """Recursively extract values from nodriver's deep_serialized_value structure."""
        if depth > 100:
            return obj
        if obj is None:
            return None
        if isinstance(obj, (str, int, float, bool)):
            return obj

        # Handle DeepSerializedValue objects
        if hasattr(obj, 'type_') and hasattr(obj, 'value'):
            return _extract_deep_value(obj.value, depth+1)
        if hasattr(obj, 'value') and not isinstance(obj, dict):
            return _extract_deep_value(obj.value, depth+1)

        if isinstance(obj, dict):
            # If it has 'type' and 'value' keys, it's a serialized wrapper
            if 'type' in obj and 'value' in obj:
                return _extract_deep_value(obj['value'], depth+1)
            # If it only has 'type' key with value 'array', 'object', etc., it's an empty collection
            if len(obj) == 1 and 'type' in obj:
                type_val = obj.get('type')
                if type_val == 'array':
                    return []
                elif type_val == 'object':
                    return {}
                elif type_val == 'null':
                    return None
            return {k: _extract_deep_value(v, depth+1) for k, v in obj.items()}

        if isinstance(obj, list):
            if len(obj) > 0:
                first = obj[0]
                if isinstance(first, list) and len(first) == 2 and isinstance(first[0], str):
                    result_dict = {}
                    for item in obj:
                        if isinstance(item, list) and len(item) == 2:
                            key, val = item
                            result_dict[key] = _extract_deep_value(val, depth+1)
                    return result_dict
            return [_extract_deep_value(item, depth+1) for item in obj]

        return obj

    if result_obj is None:
        return None

    results = None

    if isinstance(result_obj, list):
        results = _extract_deep_value(result_obj)
    elif isinstance(result_obj, dict):
        results = _extract_deep_value(result_obj)
    elif hasattr(result_obj, 'value') and result_obj.value is not None:
        results = _extract_deep_value(result_obj.value)
    elif hasattr(result_obj, 'deep_serialized_value') and result_obj.deep_serialized_value is not None:
        dsv = result_obj.deep_serialized_value
        results = _extract_deep_value(dsv)

    if results is not None and not isinstance(results, list):
        results = None

    return results


def _convert_nodriver_format(obj, depth=0):
    """Convert nodriver's serialized format to normal Python dicts/lists."""
    if depth > 100:
        return obj
    if obj is None:
        return None
    if isinstance(obj, (str, int, float, bool)):
        return obj

    if isinstance(obj, dict):
        if 'type' in obj and 'value' in obj:
            obj_type = obj.get('type')
            inner_value = obj.get('value')
            if obj_type in ('string', 'number', 'boolean', 'bigint'):
                return inner_value
            elif obj_type in ('object', 'array'):
                return _convert_nodriver_format(inner_value, depth+1)
            else:
                return _convert_nodriver_format(inner_value, depth+1)
        # Handle empty collection markers
        if len(obj) == 1 and 'type' in obj:
            type_val = obj.get('type')
            if type_val == 'array':
                return []
            elif type_val == 'object':
                return {}
            elif type_val == 'null':
                return None
        return {k: _convert_nodriver_format(v, depth+1) for k, v in obj.items()}

    if isinstance(obj, list):
        if len(obj) > 0:
            first = obj[0]
            if isinstance(first, list) and len(first) == 2 and isinstance(first[0], str):
                result_dict = {}
                for item in obj:
                    if isinstance(item, list) and len(item) == 2:
                        key, val = item
                        result_dict[key] = _convert_nodriver_format(val, depth+1)
                return result_dict
        return [_convert_nodriver_format(item, depth+1) for item in obj]

    return obj


def _parse_browser_product_result(res: Dict, store_id: str) -> Optional[Dict[str, Any]]:
    """Parse browser product response into standard product info dict."""
    # Check for successful response - must be status 200 and ok=True
    if not res.get("ok") or res.get("status") != 200:
        return None

    data = res.get("data", {})
    product = safe_get(data, ["data", "product"], {}) or {}
    if not product:
        return None

    item_id = res.get("itemId")
    item_type = res.get("itemType", "clearance")
    identifiers = safe_get(product, ["identifiers"], {}) or {}
    pricing = safe_get(product, ["pricing"], {}) or {}
    clearance = safe_get(pricing, ["clearance"], {}) or {}
    fulfillment = safe_get(product, ["fulfillment"], {}) or {}
    anchor_type = fulfillment.get("anchorStoreStatusType", "") if isinstance(fulfillment, dict) else ""
    media = safe_get(product, ["media", "images"], []) or []

    images = []
    for img in (media if isinstance(media, list) else []):
        if not isinstance(img, dict):
            continue
        u = img.get("url", "")
        if u and "<SIZE>" in str(u):
            u = str(u).replace("<SIZE>", "400")
        if u:
            images.append(u)

    stock_info = []
    total_qty = 0
    fulfillment_options = fulfillment.get("fulfillmentOptions") if isinstance(fulfillment, dict) else []
    for opt in (fulfillment_options or []):
        if not isinstance(opt, dict):
            continue
        for svc in (opt.get("services") or []):
            if not isinstance(svc, dict):
                continue
            for loc in (svc.get("locations") or []):
                if not isinstance(loc, dict):
                    continue
                loc_id = loc.get("locationId", "N/A")
                inv = loc.get("inventory") or {}
                if not isinstance(inv, dict):
                    inv = {}
                qty = inv.get("quantity", 0) or 0
                stock_info.append({
                    "Fulfillment Type": opt.get("type", "N/A"),
                    "Location ID": loc_id,
                    "In Stock": inv.get("isInStock", "N/A"),
                    "Quantity": qty,
                })
                if str(loc_id) == str(store_id):
                    try:
                        total_qty += int(qty)
                    except (ValueError, TypeError):
                        pass

    is_penny = (anchor_type == "CLEARANCE" and clearance is None)
    pct_off = clearance.get("percentageOff") if isinstance(clearance, dict) else None

    info = {
        "Type": item_type,
        "Item ID": item_id or product.get("itemId", "N/A"),
        "Brand": identifiers.get("brandName", "N/A"),
        "Name": identifiers.get("productLabel", "N/A"),
        "Original Price": (f"${pricing['value']:.2f}" if pricing.get("value") is not None else "N/A"),
        "Clearance Price": ("Potential Penny" if is_penny else
                           (f"${clearance.get('value', 0):.2f}" if clearance.get("value") is not None else "N/A")),
        "anchorStoreStatusType": anchor_type,
        "Percentage Off": (f"{pct_off}%" if pct_off else "N/A"),
        "Store SKU Number": identifiers.get("storeSkuNumber", "N/A"),
        "Stock Information": stock_info,
        "Images": images,
        "MPI In Stock": total_qty,
        "Scanned Store": store_id,
        "AisleBay": {},
    }

    return info


async def _browser_worker(
    worker_id: int,
    items: List[Tuple[str, str]],
    store_id: str,
    zip_code: str,
    proxy: Optional[str],
    batch_size: int,
    debug_callback,
    output_file: str,
    file_lock: asyncio.Lock,
    skip_aislebay: bool = False,
    skip_mpi: bool = False,
) -> List[Dict[str, Any]]:
    """
    Browser worker that fetches product details using nodriver.
    Returns list of product info dicts.
    """
    import nodriver as nd

    all_results = []
    browser = None
    local_proxy_url = None

    async def _start_nodriver_with_fallback(cfg):
        try:
            return await nd.start(config=cfg)
        except Exception as first_exc:
            msg = str(first_exc).lower()
            needs_no_sandbox = (
                "failed to connect to browser" in msg
                or "running as root" in msg
                or "no_sandbox" in msg
            )
            if not needs_no_sandbox:
                raise
            if debug_callback:
                debug_callback(f"[browser-{worker_id}] Retrying startup with no_sandbox=True")
            try:
                return await nd.start(config=cfg, no_sandbox=True)
            except TypeError as exc:
                # Older nodriver lacks the no_sandbox kwarg; surface the original
                # startup failure but keep this one chained for diagnosis.
                raise first_exc from exc

    try:
        if debug_callback:
            debug_callback(f"[browser-{worker_id}] Starting, proxy={proxy or 'DIRECT'}, items={len(items)}")

        config = _nodriver_config(nd)

        # Apply resource-saving arguments to reduce CPU/RAM usage
        _add_resource_saving_args(config)

        if proxy:
            if '@' in proxy:
                proxy_manager = _get_browser_proxy_manager()
                local_proxy_url = proxy_manager.get_local_proxy(proxy)
                if debug_callback:
                    debug_callback(f"[browser-{worker_id}] Using local proxy forwarder: {local_proxy_url}")
                from urllib.parse import urlparse
                parsed_local = urlparse(local_proxy_url)
                local_proxy_server = f"{parsed_local.hostname}:{parsed_local.port}"
                config.add_argument(f"--proxy-server={local_proxy_server}")
            else:
                config.add_argument(f"--proxy-server={proxy}")

        browser = await _start_nodriver_with_fallback(config)
        tab = browser.main_tab

        # Verify proxy is working
        if debug_callback and proxy:
            debug_callback(f"[browser-{worker_id}] Checking proxy IP...")
            try:
                await tab.get("https://api.ipify.org?format=json")
                await asyncio.sleep(2)
                ip_result = await tab.evaluate("document.body.innerText", await_promise=False)
                debug_callback(f"[browser-{worker_id}] Current IP: {ip_result}")
            except Exception as ip_err:
                debug_callback(f"[browser-{worker_id}] Could not check IP: {ip_err}")

        # Warmup - navigate to Home Depot and visit a product page to initialize session
        if debug_callback:
            debug_callback(f"[browser-{worker_id}] Loading homedepot.com for warmup...")
        await tab.get("https://www.homedepot.com")
        await asyncio.sleep(3)

        # Visit a product page to fully initialize cookies/session
        if items:
            first_item_id = items[0][0]
            if debug_callback:
                debug_callback(f"[browser-{worker_id}] Visiting product page to initialize session...")
            await tab.get(f"https://www.homedepot.com/p/{first_item_id}")
            await asyncio.sleep(3)

        # Process items in batches
        for i in range(0, len(items), batch_size):
            batch = items[i:i + batch_size]
            batch_items = [{"itemId": iid, "type": itype} for iid, itype in batch]

            if debug_callback:
                debug_callback(f"[browser-{worker_id}] Processing batch {i//batch_size + 1}: {len(batch)} items")

            try:
                results = await _browser_make_batch_request(tab, batch_items, store_id, zip_code, debug_callback)

                # Parse results
                batch_products = []
                for res in results:
                    res = _convert_nodriver_format(res)
                    info = _parse_browser_product_result(res, store_id)
                    if info:
                        batch_products.append(info)

                # Fetch MPI (stock) data
                if batch_products and not skip_mpi:
                    item_ids = [p.get("Item ID") for p in batch_products if p.get("Item ID")]
                    if item_ids:
                        try:
                            mpi_map = await _browser_fetch_mpi_batch(tab, item_ids, store_id, 25, debug_callback)
                            for p in batch_products:
                                item_id = p.get("Item ID")
                                if item_id and item_id in mpi_map:
                                    mpi_info = mpi_map[item_id]
                                    p["MPI In Stock"] = mpi_info.get("total_qty", 0)
                                    # Update price if MPI has different value
                                    if mpi_info.get("mpi_price") is not None:
                                        try:
                                            current = p.get("Original Price")
                                            current_val = float(current.replace("$", "")) if current and current != "N/A" else None
                                            mpi_price = float(mpi_info["mpi_price"])
                                            if current_val is None or abs(mpi_price - current_val) > 0.01:
                                                p["Original Price"] = f"${mpi_price:.2f}"
                                        except (ValueError, TypeError, KeyError):
                                            pass
                        except Exception as mpi_err:
                            if debug_callback:
                                debug_callback(f"[browser-{worker_id}] MPI error: {mpi_err}")

                # Fetch aisle/bay info if not skipped
                if not skip_aislebay and batch_products:
                    skus_and_store = [(p.get("Store SKU Number"), store_id) for p in batch_products
                                      if p.get("Store SKU Number") and p.get("Store SKU Number") != "N/A"]
                    if skus_and_store:
                        try:
                            aislebay_map = await _browser_fetch_aislebay_batch(tab, skus_and_store, debug_callback)
                            for p in batch_products:
                                sku = p.get("Store SKU Number")
                                if sku and sku in aislebay_map:
                                    p["AisleBay"] = aislebay_map[sku]
                        except Exception as ab_err:
                            if debug_callback:
                                debug_callback(f"[browser-{worker_id}] AisleBay error: {ab_err}")

                all_results.extend(batch_products)

                # Write incrementally
                if output_file and batch_products:
                    async with file_lock:
                        with open(output_file, "a", encoding="utf-8") as f:
                            fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                            try:
                                for p in batch_products:
                                    f.write(json.dumps(p) + "\n")
                            finally:
                                fcntl.flock(f.fileno(), fcntl.LOCK_UN)

                if debug_callback:
                    debug_callback(f"[browser-{worker_id}] Batch done: {len(batch_products)} products")

            except Exception as e:
                if debug_callback:
                    debug_callback(f"[browser-{worker_id}] Batch error: {e}")
                # Try to recover
                if "Execution context was destroyed" in str(e):
                    try:
                        await tab.get("https://www.homedepot.com")
                        await asyncio.sleep(3)
                    except Exception:
                        pass

            await asyncio.sleep(0.5)

        if debug_callback:
            debug_callback(f"[browser-{worker_id}] DONE: {len(all_results)} products")

    except Exception as e:
        if debug_callback:
            debug_callback(f"[browser-{worker_id}] Session error: {e}")
        import traceback
        traceback.print_exc()
        raise

    finally:
        if browser:
            try:
                browser.stop()
            except Exception:
                pass

    return all_results


async def run_browser_mode(
    items: List[Tuple[str, str]],
    store_id: str,
    zip_code: str,
    user_id: str,
    proxies: List[str],
    num_browsers: int,
    batch_size: int,
    debug: bool,
    skip_aislebay: bool = False,
    skip_mpi: bool = False,
    keep_zero: bool = False,
) -> List[Dict[str, Any]]:
    """
    Run product fetching in browser mode with multiple parallel browsers.
    """
    def debug_callback(msg):
        if debug:
            logging.debug(msg)
            logger.debug(msg)

    if not items:
        logging.warning("No items to process in browser mode")
        return []

    # Output file for incremental writes
    output_file = f"all_products_{user_id}_{store_id}.ndjson"
    # Clear the file
    open(output_file, "w").close()

    file_lock = asyncio.Lock()

    # Determine actual number of browsers
    actual_browsers = min(num_browsers, len(items))
    if proxies:
        actual_browsers = min(actual_browsers, len(proxies))

    logging.info(f"[browser] Starting {actual_browsers} browser session(s) for {len(items)} items")
    logger.info(f"[browser] Starting {actual_browsers} browser session(s) for {len(items)} items")

    # Distribute items across workers
    worker_items = [[] for _ in range(actual_browsers)]
    for i, item in enumerate(items):
        worker_items[i % actual_browsers].append(item)

    # Assign proxies - randomly select from available proxies
    worker_proxies = []
    if proxies:
        # Shuffle proxies and pick unique ones for each worker
        shuffled_proxies = proxies.copy()
        random.shuffle(shuffled_proxies)
        for i in range(actual_browsers):
            proxy = shuffled_proxies[i % len(shuffled_proxies)]
            worker_proxies.append(proxy)
            logging.info(f"[browser] Worker {i}: {len(worker_items[i])} items, proxy={proxy}")
    else:
        for i in range(actual_browsers):
            worker_proxies.append(None)
            logging.info(f"[browser] Worker {i}: {len(worker_items[i])} items, proxy=DIRECT")

    # Create tasks
    tasks = []
    for i in range(actual_browsers):
        task = asyncio.create_task(_browser_worker(
            worker_id=i,
            items=worker_items[i],
            store_id=store_id,
            zip_code=zip_code,
            proxy=worker_proxies[i],
            batch_size=batch_size,
            debug_callback=debug_callback,
            output_file=output_file,
            file_lock=file_lock,
            skip_aislebay=skip_aislebay,
            skip_mpi=skip_mpi,
        ))
        tasks.append(task)

    # Wait for all workers
    results_lists = await asyncio.gather(*tasks, return_exceptions=True)

    # Collect results
    all_results = []
    for res in results_lists:
        if isinstance(res, list):
            all_results.extend(res)
        elif isinstance(res, Exception):
            logging.error(f"[browser] Worker error: {res}")

    # Filter results - for clearance items, keep them if they have valid clearance data
    # even if stock is 0 (user may want to check other stores)
    filtered = []
    if debug:
        logger.debug(f"[browser] Filtering {len(all_results)} products, keep_zero={keep_zero}")
    for p in all_results:
        stock = p.get("MPI In Stock", 0) or 0
        has_clearance = (p.get("Clearance Price") not in [None, "N/A"]) or (p.get("Percentage Off") not in [None, "N/A"])

        if p.get("Type") == "clearance":
            # For clearance items, require valid clearance data
            if not has_clearance:
                if debug:
                    logger.debug(f"[browser] Filtered out (no clearance): {p.get('Item ID')}")
                continue
            # Keep clearance items even with 0 stock (user may check other stores)
            filtered.append(p)
        else:
            # For non-clearance items (penny), require stock unless keep_zero is True
            if not keep_zero and stock == 0:
                if debug:
                    logger.debug(f"[browser] Filtered out (zero stock): {p.get('Item ID')} stock={stock}")
                continue
            filtered.append(p)

    if debug:
        logger.debug(f"[browser] After filtering: {len(filtered)} products")

    # Sort: penny first, then by discount
    def sort_key(p):
        if p.get("Type") == "penny":
            return (0, 0)
        pct = p.get("Percentage Off", "0%")
        if pct == "N/A":
            return (1, 0)
        return (1, -parse_percentage_off(pct))

    filtered.sort(key=sort_key)

    # Write final JSON
    # Same contract as the API path: these items came from clearance signals,
    # so each one demonstrably existed minutes ago. Resolving none of them means
    # the browser never worked or the gateway refused us -- not that the store
    # emptied -- and writing that out as "[]" is indistinguishable from a real
    # answer to everything downstream, including the link handed to the user.
    attempted = len(items) if items else 0
    coverage = (len(filtered) / attempted) if attempted else 1.0
    if attempted and coverage < ENRICH_MIN_COVERAGE:
        logging.error(
            "[browser] Enrichment resolved only %d of %d clearance item(s) for store %s "
            "(%.0f%%). Refusing to write that out as the store's contents.",
            len(filtered), attempted, store_id, 100 * coverage,
        )
        raise EnrichmentBlockedError(
            "browser enrichment resolved %d/%d items for store %s"
            % (len(filtered), attempted, store_id)
        )

    out_name = f"all_products_{user_id}_{store_id}.json"
    with open(out_name, "w") as f:
        json.dump(filtered, f, indent=4)
    logging.info(f"[browser] Saved {len(filtered)} items to '{out_name}'")

    # Cleanup ndjson
    try:
        os.remove(output_file)
    except OSError:
        pass

    return filtered


# ---------------------------------------------------------------------------
# CLI / Main
# ---------------------------------------------------------------------------
# Absolute default for the proxy pool file; see the --proxy-file help below.
DEFAULT_PROXY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxies.txt")


def parse_args():
    p = argparse.ArgumentParser(description="Async fetch product + aisle/bay details (clearance + penny).")
    # Absolute default -- a bare relative name silently yields an empty pool
    # whenever the process CWD is not the repo root (systemd, cron, any
    # launcher with its own WorkingDirectory).
    p.add_argument("--proxy-file", default=DEFAULT_PROXY_FILE)
    p.add_argument("--no-proxy", action="store_true")
    p.add_argument("--store-ids", default=None, help="Comma-separated list of store IDs")
    p.add_argument("--store-id", help="Single store ID")
    p.add_argument("--zip-code", required=True)
    p.add_argument("--user-id", required=True)
    p.add_argument("--input-file", default="clearance_item_ids.txt")
    p.add_argument("--fast-summary", action="store_true", help="Input file contains lightweight summary lines (itemId/pricing/fulfillment). Use single GraphQL call per item for images/identifiers.")
    p.add_argument("--item-id")
    p.add_argument("--output-file", default="all_products.json")
    p.add_argument("--ndjson-log", default="product_log.ndjson")
    p.add_argument("--max-workers", type=int, default=DEFAULT_MAX_WORKERS)
    # New CLI flags for tuning
    p.add_argument("--max-connections", type=int, default=2000, help="Max total HTTP connections for the async client pool.")
    p.add_argument("--mpi-chunk", type=int, default=DEFAULT_MPI_CHUNK, help="Batch size for mediaPriceInventory.")
    p.add_argument("--no-aislebay", action="store_true", help="Skip Aisle/Bay lookups for maximum speed.")
    p.add_argument("--no-mpi", action="store_true", help="Skip mediaPriceInventory merge step.")
    p.add_argument("--debug", action="store_true")
    p.add_argument("--browser", action="store_true", help="Use browser mode to bypass Akamai bot detection")
    p.add_argument("--multi-browser", type=int, default=1, help="Number of browser sessions to run in parallel (default: 1)")
    args = p.parse_args()

    if not args.store_id and not args.store_ids:
        p.error("You must provide either --store-id or --store-ids.")

    return args

def _normalize_proxy_line(raw: str) -> Optional[str]:
    s = (raw or "").strip()
    if not s or s.startswith("#"):
        return None

    if "://" in s:
        p = urlsplit(s)
        if not p.hostname or not p.port:
            return None
        scheme = (p.scheme or "http").lower()
        if p.username is not None:
            user = quote(p.username, safe="")
            pwd = quote(p.password or "", safe="")
            return f"{scheme}://{user}:{pwd}@{p.hostname}:{p.port}"
        return f"{scheme}://{p.hostname}:{p.port}"

    if "@" in s:
        return _normalize_proxy_line(f"http://{s}")

    parts = s.split(":", 3)
    if len(parts) == 4:
        host, port, user, pwd = parts
        try:
            int(port)
        except Exception:
            return None
        return f"http://{quote(user, safe='')}:{quote(pwd, safe='')}@{host}:{port}"
    if len(parts) == 2:
        host, port = parts
        try:
            int(port)
        except Exception:
            return None
        return f"http://{host}:{port}"
    return None


def load_proxies(path: Optional[str]) -> List[str]:
    if not path or not os.path.exists(path):
        logging.info("No proxy file; using direct connections")
        return []
    out = []
    for line in Path(path).read_text().splitlines():
        proxy = _normalize_proxy_line(line)
        if not proxy:
            continue
        out.append(proxy)
    before = len(out)
    out = list(dict.fromkeys(out))
    random.shuffle(out)
    logging.info(f"Loaded {len(out)} proxies from {path} (dedup {before}->{len(out)}, randomized)")
    return out

async def amain():
    global DEBUG_MODE, SKIP_AISLEBAY, SKIP_MPI, MPI_CHUNK
    args = parse_args()
    DEBUG_MODE = args.debug
    # Set global tuning flags from args
    SKIP_AISLEBAY = bool(args.no_aislebay)
    SKIP_MPI = bool(args.no_mpi)
    MPI_CHUNK = max(5, int(args.mpi_chunk))
    logging.basicConfig(
        level=logging.DEBUG if DEBUG_MODE else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        filename=("products_debug.log" if DEBUG_MODE else None),
    )
    if DEBUG_MODE:
        # Keep the debug log readable: we log full HTTP exchanges ourselves.
        for noisy in ("httpx", "httpcore", "hpack", "h2"):
            logging.getLogger(noisy).setLevel(logging.WARNING)

    # Fresh identity per run
    generate_run_identity()

    proxies = [] if args.no_proxy else load_proxies(args.proxy_file)
    proxy_pool = ProxyPool(proxies) if proxies else None

    # Nearby stores from CLI only
    if args.store_ids:
        store_ids_list = [s.strip() for s in args.store_ids.split(",") if s.strip()]
        primary_store = store_ids_list[0]
        near_by = store_ids_list[1:]
        all_stores = store_ids_list
    else:
        primary_store = args.store_id
        near_by = []
        all_stores = [primary_store]

    ndjson_log = Path(args.ndjson_log) if args.ndjson_log else None

    client_pool = ClientPool(
        proxy_pool,
        max_connections=max(args.max_connections, args.max_workers * 2),
        max_keepalive=max(args.max_workers, 128),
    )

    # Optional cookie-seeding is intentionally skipped; the GraphQL calls themselves
    # are logged and are the only required network operations for this tool.

    # Single item mode
    if args.item_id:
        info = await process_item(
            args.item_id,
            "clearance",
            primary_store,
            args.zip_code,
            near_by,
            ndjson_log,
            client_pool,
            proxy_pool,
        )
        if info:
            await fetch_mpi_merge(primary_store, [info], client_pool, proxy_pool)
            Path(args.output_file).write_text(json.dumps(info, indent=4))
            logging.info(f"Single-item details saved to '{args.output_file}'.")
        else:
            logging.warning(f"No product details retrieved for item '{args.item_id}'.")
        await client_pool.close()
        return

    # Batch mode
    inp = Path(args.input_file)
    if not inp.exists():
        logging.error(f"Input file not found: {args.input_file}")
        await client_pool.close()
        return

    items: List[Tuple[str, str]] = []
    summary_lines: List[Dict[str, Any]] = []
    for raw in inp.read_bytes().splitlines():
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except Exception:
            continue
        # If the line looks like the "first pass" summary (has pricing + fulfillment), collect for fast mode
        if isinstance(obj, dict) and ("pricing" in obj and "fulfillment" in obj and "itemId" in obj):
            summary_lines.append(obj)
        else:
            _id = obj.get("itemId")
            _type = obj.get("type")
            if _id and _type in ("clearance", "penny"):
                items.append((_id, _type))

    if (args.fast_summary or (summary_lines and not items)):
        # FAST PATH: build minimal cards using one GraphQL per item (images + identifiers)
        out_name = f"all_products_{args.user_id}_{primary_store}.json"
        results: List[Dict[str, Any]] = []

        # High-concurrency gather
        sem = asyncio.Semaphore(max(10, args.max_workers))
        async def _one(line: Dict[str, Any]):
            async with sem:
                return await fast_fetch_from_summary_line(line, primary_store, args.zip_code, client_pool, proxy_pool)

        tasks = [asyncio.create_task(_one(sl)) for sl in summary_lines]
        for coro in asyncio.as_completed(tasks):
            res = await coro
            if res:
                results.append(res)

        # Filter out zero-stock for speed/noise reduction
        filtered = [p for p in results if (p.get("MPI In Stock", 0) or 0) > 0]

        # Sort: keep "summary" type grouped, no discount computation needed
        filtered.sort(key=lambda p: (p.get("Brand",""), p.get("Name","")))

        with open(out_name, "w") as f:
            json.dump(filtered, f, indent=4)
        logging.info(f"Saved {len(filtered)} fast-summary items for store {primary_store} to '{out_name}'.")
        await client_pool.close()
        return

    if not items:
        logging.warning("No valid items found in the input file.")
        await client_pool.close()
        return

    # Browser mode - use nodriver to bypass Akamai
    if args.browser:
        if not _check_nodriver_available():
            logging.error("[browser] nodriver not available. Install with: pip install nodriver")
            logger.error("[browser] nodriver not available. Install with: pip install nodriver")
            await client_pool.close()
            raise SystemExit(2)

        logging.info(f"[browser] Browser mode enabled with {args.multi_browser} session(s)")
        logger.info(f"[browser] Browser mode enabled with {args.multi_browser} session(s)")

        try:
            for store in all_stores:
                await run_browser_mode(
                    items=items,
                    store_id=store,
                    zip_code=args.zip_code,
                    user_id=args.user_id,
                    proxies=proxies,
                    num_browsers=args.multi_browser,
                    batch_size=20,
                    debug=args.debug,
                    skip_aislebay=SKIP_AISLEBAY,
                    skip_mpi=SKIP_MPI,
                    keep_zero=False,
                )
        finally:
            # Cleanup proxy manager
            if _browser_proxy_manager is not None:
                _browser_proxy_manager.cleanup()

        await client_pool.close()
        return

    # Per-store, high concurrency; filter zero stock by default (keep_zero=False)
    for store in all_stores:
        await run_store(
            store,
            items,
            args.zip_code,
            near_by,
            False,
            ndjson_log,
            client_pool,
            proxy_pool,
            args.max_workers,
            args.user_id,
        )

    await client_pool.close()

def main():
    try:
        if HAVE_UVLOOP:
            asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
        asyncio.run(amain())
    except EnrichmentBlockedError as exc:
        # Distinct from a crash and from an empty store: the run was refused, so
        # it says nothing about this store's stock. The caller must not present
        # it, cache it, or charge a quota slot for it.
        logging.error("Enrichment blocked: %s", exc)
        sys.exit(EXIT_ALL_BLOCKED)
    except KeyboardInterrupt:
        pass

if __name__ == "__main__":
    main()
