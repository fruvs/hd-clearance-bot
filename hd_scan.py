#!/usr/bin/env python3
"""
Home Depot Product Scanner (GraphQL, productClientOnlyProduct)

Mirrors the PIP GraphQL request and writes results to JSONL.
- You specify an item (itemId / OMS item id) and where to scan:
  * --store STORE_ID            # scan a single store (storeId must exist in stores file)
  * --state NY                  # scan every store under a given state (2-letter key in JSON)
  * --scanall                   # scan all stores across all states in the JSON
- Uses the provided stores_by_state.json to get storeId + zipCode for each store.
- Writes one JSON object per line to the output file (JSONL).
- Sends hard-coded cookies/headers to mirror the working browser context.
- Supports robust retry/backoff and connection pooling; includes a --debug mode
  that logs all requests and responses to a .log file (and one-liners to stderr).

USAGE EXAMPLES:
  python3 hd_scan.py --item 319591421 --store 1235 --output cicero.jsonl
  python3 hd_scan.py --item 319591421 --state NY --output ny.jsonl
  python3 hd_scan.py --item 319591421 --scanall --output all.jsonl --workers 80 --debug

Requires: Python 3.9+ and the 'requests' package.

NOTE ON TRANSPORT
-----------------
This tool sends requests through ``requests``, which presents Python's TLS
handshake. The gateway fingerprints that handshake, so these calls return
``206 GenericError`` regardless of how correct the headers are -- a matched
Chrome User-Agent does not help, verified directly.

Working against the current gateway requires curl_cffi with Chrome
impersonation, as ``itemsearchworking.py`` uses. The header identity below is
kept aligned with ``browser_identity`` so that when this transport is ported,
the fingerprint is already consistent.
"""

import argparse
import concurrent.futures as cf
import json
import logging
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from urllib.parse import quote
from typing import Any, Dict, List, Optional
import threading
import subprocess

import browser_identity

logger = logging.getLogger(__name__)

try:
    import requests  # type: ignore
except Exception:
    logger.error("This script requires the 'requests' package. Install with: pip install requests")
    raise

from urllib3.util.retry import Retry  # type: ignore
from requests.adapters import HTTPAdapter  # type: ignore

DEFAULT_STORES_FILE = os.environ.get("STORES_BY_STATE_FILE", "stores_by_state.json")
DEFAULT_OUTPUT = "results.jsonl"
# System-aware worker count: default scales with CPU cores, capped at 96.
# Override with HD_SCAN_WORKERS env var.
DEFAULT_WORKERS = int(os.getenv("HD_SCAN_WORKERS", str(min(96, max(4, (os.cpu_count() or 4) * 4)))))
ENDPOINT = "https://www.homedepot.com/federation-gateway/graphql?opname=productClientOnlyProduct"

# --- Runtime-provided cookies/headers ---
# Do not hard-code sensitive cookie/token material in source control.
HARD_CODED_COOKIES = os.getenv("HD_SCAN_HEAVY_COOKIE", "")

def _load_json_env(name: str, default):
    raw = os.getenv(name, "")
    if not raw:
        return default
    try:
        return json.loads(raw)
    except Exception:
        return default


HARD_CODED_EXTRA_HEADERS: Dict[str, str] = _load_json_env("HD_SCAN_EXTRA_HEADERS_JSON", {})

# Optional loyalty payload for environments where it is needed.
LOYALTY_MEMBERSHIP_INPUT = _load_json_env("HD_SCAN_LOYALTY_MEMBERSHIP_JSON", {})
DEFAULT_X_CUSTOMER_ROLE = os.getenv("HD_SCAN_X_CUSTOMER_ROLE", HARD_CODED_EXTRA_HEADERS.get("x-customer-role", ""))
DEFAULT_X_CUSTOMER_TYPE = os.getenv("HD_SCAN_X_CUSTOMER_TYPE", HARD_CODED_EXTRA_HEADERS.get("x-customer-type", ""))
DEFAULT_X_SEGMENT_ID = os.getenv("HD_SCAN_X_SEGMENT_ID", HARD_CODED_EXTRA_HEADERS.get("x-segment-id", ""))
DEFAULT_X_EXPERIENCE_NAME = os.getenv("HD_SCAN_X_EXPERIENCE_NAME", HARD_CODED_EXTRA_HEADERS.get("x-experience-name", ""))
DEFAULT_X_HD_DC = os.getenv("HD_SCAN_X_HD_DC", HARD_CODED_EXTRA_HEADERS.get("x-hd-dc", "origin"))
DEFAULT_X_USER_ID = os.getenv("HD_SCAN_X_USER_ID", HARD_CODED_EXTRA_HEADERS.get("x-user-id", ""))
DEFAULT_X_SVOC_ID = os.getenv(
    "HD_SCAN_X_SVOC_ID",
    HARD_CODED_EXTRA_HEADERS.get("x-svoc-id", (LOYALTY_MEMBERSHIP_INPUT or {}).get("svocID", "")),
)
DEFAULT_X_API_COOKIES = os.getenv("HD_SCAN_X_API_COOKIES", HARD_CODED_EXTRA_HEADERS.get("x-api-cookies", ""))

# Minimal cookie set (avoid dynamic bot-manager cookies).
#
# The ZIPs here were the author's own delivery and store-finder ZIPs, captured
# from a live session and committed thirty lines below the comment above that
# forbids exactly that. They locate a person. Default to Home Depot's own
# headquarters ZIP instead, and let a deployment set its own.
_DELIVERY_ZIP = os.getenv("HD_DELIVERY_ZIP", "30339")
_STOREFINDER_ZIP = os.getenv("HD_STOREFINDER_ZIP", _DELIVERY_ZIP)
COOKIES_MINIMAL = (
    f"DELIVERY_ZIP={_DELIVERY_ZIP}; DELIVERY_ZIP_TYPE=USER; "
    "THD_LOCALIZER=" + quote(json.dumps({
        "THD_STRFINDERZIP": _STOREFINDER_ZIP,
        "THD_INTERNAL": "0",
        "THD_FORCE_LOC": "0",
        "WORKFLOW": "LOCALIZED_BY_STORE",
    }, separators=(",", ":")), safe="")
)

# Thread-local session holder so each worker thread reuses its own Session (keep-alive)
THREAD_LOCAL = threading.local()

# ---- Debug logging (request/response) ----
DEBUG_ENABLED: bool = False
DEBUG_FILE: Optional[str] = None
try:
    DEBUG_LOCK = threading.Lock()
except Exception:
    DEBUG_LOCK = None  # Fallback if threading is unavailable

def set_debug(path: str) -> None:
    """Enable debug logs and clear/create the debug file."""
    global DEBUG_ENABLED, DEBUG_FILE
    DEBUG_ENABLED = True
    DEBUG_FILE = path
    with open(DEBUG_FILE, "w", encoding="utf-8") as f:
        f.write(f"===== HD Scanner Log started {datetime.now(timezone.utc).isoformat()} =====\n")

def debug_write(obj: Dict[str, Any]) -> None:
    """Write a compact, human-friendly log entry to the .log file and a one-liner to stderr."""
    if not DEBUG_ENABLED or not DEBUG_FILE:
        return
    ts = obj.get("ts") or datetime.now(timezone.utc).isoformat()
    typ = str(obj.get("type", "log")).upper()
    lines: List[str] = [f"[{ts}] {typ}"]
    # Common fields
    for key in ("state", "storeId", "zipCode", "itemId", "endpoint", "http_status", "content_type", "duration_ms"):
        if key in obj and obj[key] not in (None, ""):
            lines.append(f"  {key}: {obj[key]}")
    # Mode / fallback mode labels
    if "mode" in obj:
        lines.append(f"  mode: {obj['mode']}")
    if "fallback_mode" in obj:
        lines.append(f"  fallback_mode: {obj['fallback_mode']}")
    # Optional text/preview
    preview = obj.get("text")
    if preview:
        s_file = str(preview)
        lines.append("  text: " + s_file)
    # Errors
    if obj.get("error"):
        lines.append(f"  error: {obj['error']}")
    # REQUEST HEADERS
    if "request_headers" in obj and isinstance(obj["request_headers"], dict):
        lines.append("REQUEST HEADERS:")
        for k in sorted(obj["request_headers"]):
            lines.append(f"  {k}: {obj['request_headers'][k]}")
    # REQUEST BODY
    if "request_body" in obj and obj["request_body"] is not None:
        lines.append("REQUEST BODY:")
        body = obj["request_body"]
        if isinstance(body, (bytes, bytearray)):
            try:
                body = body.decode("utf-8")
            except Exception:
                body = "<non-decodable bytes>"
        try:
            parsed = json.loads(body)
            pretty = json.dumps(parsed, indent=2, ensure_ascii=False)
            lines.append(pretty)
        except Exception:
            lines.append(str(body))
    # RESPONSE HEADERS
    if "response_headers" in obj and isinstance(obj["response_headers"], dict):
        lines.append("RESPONSE HEADERS:")
        for k in sorted(obj["response_headers"]):
            lines.append(f"  {k}: {obj['response_headers'][k]}")
    # RESPONSE BODY
    if "response_body" in obj and obj["response_body"] is not None:
        lines.append("RESPONSE BODY:")
        body = obj["response_body"]
        if isinstance(body, (bytes, bytearray)):
            try:
                body = body.decode("utf-8")
            except Exception:
                body = "<non-decodable bytes>"
        lines.append(str(body))

    entry = "\n".join(lines) + "\n"
    if DEBUG_LOCK:
        DEBUG_LOCK.acquire()
    try:
        with open(DEBUG_FILE, "a", encoding="utf-8") as f:
            f.write(entry)
    finally:
        if DEBUG_LOCK:
            DEBUG_LOCK.release()
    # One-liner summary to stderr
    try:
        status = obj.get("http_status", "")
        err = obj.get("error", "")
        text = obj.get("text")
        text_part = ""
        if text:
            s = str(text)
            if len(s) > 400:
                s = s[:400] + " …(truncated)…"
            s = s.replace("\n", " ").replace("\r", " ")
            text_part = f" text={s}"
        logger.debug("[%s] store=%s item=%s status=%s %s%s", typ, obj.get('storeId'), obj.get('itemId'), status, ('err='+str(err)) if err else '', text_part)
    except Exception:
        pass

def get_thread_session(poolsize: int, retries: int, backoff: float) -> requests.Session:
    """Return a thread-local requests.Session with pooled connections and retries."""
    sess = getattr(THREAD_LOCAL, "session", None)
    if sess is None:
        sess = create_session(poolsize=poolsize, retries=retries, backoff=backoff)
        THREAD_LOCAL.session = sess
    return sess

def create_session(poolsize: int, retries: int, backoff: float) -> requests.Session:
    sess = requests.Session()
    retry = Retry(
        total=retries,
        read=retries,
        connect=retries,
        status=retries,
        backoff_factor=backoff,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=frozenset(["GET", "POST"]),
        raise_on_status=False,
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(pool_connections=poolsize, pool_maxsize=poolsize, max_retries=retry)
    sess.mount("https://", adapter)
    sess.mount("http://", adapter)
    return sess

# GraphQL query – include fields to populate itemUrl, imageUrl, upc, pricing, inventory
GRAPHQL_QUERY = r"""
query productClientOnlyProduct(
  $itemId: String!,
  $storeId: String,
  $zipCode: String,
  $isBrandPricingPolicyCompliant: Boolean,
  $skipSpecificationGroup: Boolean = true,
  $skipFavoriteCount: Boolean = true,
  $skipPaintDetails: Boolean = true,
  $skipInstallServices: Boolean = true,
  $skipKPF: Boolean = true,
  $skipSubscribeAndSave: Boolean = true,
  $loyaltyMembershipInput: LoyaltyMembershipInput,
  $dataSource: String
) {
  product(itemId: $itemId, dataSource: $dataSource, loyaltyMembershipInput: $loyaltyMembershipInput) {
    itemId
    identifiers {
      brandName
      productLabel
      modelNumber
      canonicalUrl
      upc
    }
    pricing(storeId: $storeId, isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant) {
      value
      unitOfMeasure
      alternate {
        unit {
          value
          unitsPerCase
          caseUnitOfMeasure
        }
        bulk {
          value
          pricePerUnit
          thresholdQuantity
        }
      }
      clearance {
        value
        dollarOff
        percentageOff
        unitsClearancePrice
      }
      conditionalPromotions {
        description { shortDesc }
        dates { start end }
        reward { tiers { minPurchaseQuantity rewardPercent } }
      }
    }
    fulfillment(storeId: $storeId, zipCode: $zipCode) {
      anchorStoreStatusType
      onlineStoreStatusType
      fulfillmentOptions {
        type
        services {
          type
          deliveryDates { startDate endDate }
          hasFreeShipping
          totalCharge
          locations {
            locationId
            storeName
            state
            inventory {
              quantity
              isInStock
              isOutOfStock
              isUnavailable
              isLimitedQuantity
            }
          }
        }
      }
    }
    info {
      minimumOrderQuantity
      unitOfMeasureCoverage
    }
    badges { name label message }
    reviews { ratingsReviews { averageRating totalReviews } }
    media { images { url sizes } }
  }
}
""".strip()


def load_stores(path: str) -> Dict[str, List[Dict[str, Any]]]:
    if not os.path.exists(path):
        # Fall back to /mnt/data (useful if running where the file is alongside this script)
        alt = os.path.join("/mnt/data", os.path.basename(path))
        if os.path.exists(alt):
            path = alt
        else:
            raise FileNotFoundError(f"Stores file not found at {path} (or {alt})")
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def iter_targets(
    stores_by_state: Dict[str, List[Dict[str, Any]]],
    store_id: Optional[str],
    state_key: Optional[str],
    scan_all: bool
):
    """
    Yield tuples of (state, store_dict) based on command-line filters.
    store_dict has keys: storeId, zipCode, Name, Phone, Address
    """
    if scan_all:
        for st, lst in stores_by_state.items():
            for s in lst:
                yield st, s
        return

    if state_key:
        st = state_key.strip().upper()
        if st not in stores_by_state:
            valid = ", ".join(sorted(stores_by_state.keys()))
            raise SystemExit(f"State '{st}' not found in stores file. Valid keys: {valid}")
        for s in stores_by_state[st]:
            yield st, s
        return

    if store_id:
        sid = str(store_id).strip()
        found = None
        found_state = None
        for st, lst in stores_by_state.items():
            for s in lst:
                if str(s.get("storeId")) == sid:
                    found = s
                    found_state = st
                    break
            if found:
                break
        if not found:
            raise SystemExit(f"StoreId '{sid}' not found in any state within the stores file.")
        yield found_state, found
        return

    raise SystemExit("You must specify one of --store, --state, or --scanall")


def default_headers(cookie_mode: str = "minimal") -> Dict[str, str]:
    # Hard-coded headers to mirror the working browser context, but keep them lean by default
    base = {
        "accept": "*/*",
        "content-type": "application/json",
        "accept-language": "en-US,en;q=0.9",
        "user-agent": "Mozilla/5.0 (X11: Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HDScanner/1.0 Safari/537.36",
        "origin": "https://www.homedepot.com",
        "referer": "https://www.homedepot.com/",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
    }
    # Choose cookie set
    if cookie_mode == "heavy":
        cookie_val = HARD_CODED_COOKIES or COOKIES_MINIMAL
    elif cookie_mode == "none":
        cookie_val = ""
    else:
        cookie_val = COOKIES_MINIMAL
    base["cookie"] = cookie_val

    # Only include extra x- headers when using 'heavy' mode, otherwise omit to reduce bot triggers
    if cookie_mode == "heavy":
        base.update(HARD_CODED_EXTRA_HEADERS)

    return base


def build_payload(item_id: str, store_id: str, zip_code: str) -> Dict[str, Any]:
    variables = {
        "itemId": str(item_id),
        "storeId": str(store_id),
        "zipCode": str(zip_code),

        # flags
        "isBrandPricingPolicyCompliant": True,
        "skipSpecificationGroup": True,
        "skipFavoriteCount": True,
        "skipPaintDetails": True,
        "skipInstallServices": True,
        "skipKPF": True,
        "skipSubscribeAndSave": True,

        # match working cURL context
        "loyaltyMembershipInput": LOYALTY_MEMBERSHIP_INPUT or None,
        "dataSource": None,
    }
    return {
        "operationName": "productClientOnlyProduct",
        "variables": variables,
        "query": GRAPHQL_QUERY,
    }


def normalize_record(
    state_key: str,
    store: Dict[str, Any],
    item_id: str,
    resp_json: Dict[str, Any]
) -> Dict[str, Any]:
    product = (resp_json or {}).get("data", {}).get("product") or {}
    identifiers = product.get("identifiers") or {}
    pricing = product.get("pricing") or {}
    clearance = pricing.get("clearance") or {}
    fulfillment = product.get("fulfillment") or {}
    media = product.get("media") or {}

    # Inventory quantity for the requested store
    inventory_qty = None
    for fo in fulfillment.get("fulfillmentOptions") or []:
        for svc in fo.get("services") or []:
            for loc in svc.get("locations") or []:
                if str(loc.get("locationId")) == str(store.get("storeId")):
                    inv = loc.get("inventory") or {}
                    inventory_qty = inv.get("quantity")
                    break
            if inventory_qty is not None:
                break
        if inventory_qty is not None:
            break

    # Image URL (first image, pick a sane size)
    image_url = None
    try:
        images = media.get("images") or []
        if images:
            u = images[0].get("url") or None
            if u:
                image_url = u.replace("<SIZE>", "600")
    except Exception:
        image_url = None

    # Canonical URL
    item_url = None
    canonical = identifiers.get("canonicalUrl")
    if canonical:
        if canonical.startswith("http"):
            item_url = canonical
        else:
            item_url = f"https://www.homedepot.com{canonical}"
    elif identifiers.get("itemId") or item_id:
        item_url = f"https://www.homedepot.com/p/{identifiers.get('itemId') or item_id}"

    def na_or(v):
        return v if v not in (None, "") else "N/A"

    out = {
        "itemId": na_or(identifiers.get("itemId") or item_id),
        "brandName": na_or(identifiers.get("brandName")),
        "productLabel": na_or(identifiers.get("productLabel")),
        "itemUrl": item_url or f"https://www.homedepot.com/p/{item_id}",
        "imageUrl": image_url,
        "upc": na_or(identifiers.get("upc")),
        "storeId": str(store.get("storeId")),
        "storeZipCode": str(store.get("zipCode")),
        "value": na_or(pricing.get("value")),
        "dollarOff": na_or(clearance.get("dollarOff")),
        "percentageOff": na_or(clearance.get("percentageOff")),
        "clearanceValue": na_or(clearance.get("value")),
        "inStoreStock": na_or(inventory_qty),
        "AisleBay": {"Aisle": "N/A", "Bay": "N/A", "Location Description": "N/A"},
    }
    return out


def do_request(session: requests.Session, headers: Dict[str, str], payload: Dict[str, Any], timeout_s: float, ctx: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Send the POST using a prepared request so we can log the exact bytes sent.
    When DEBUG is enabled, the .log will include full request headers and JSON body.
    """
    try:
        # Prepare request to capture final headers/body
        req = requests.Request("POST", ENDPOINT, headers=headers, json=payload)
        prepped = session.prepare_request(req)
        if DEBUG_ENABLED:
            try:
                body_text = None
                if prepped.body is not None:
                    try:
                        body_text = prepped.body.decode("utf-8") if isinstance(prepped.body, (bytes, bytearray)) else str(prepped.body)
                    except Exception:
                        body_text = "<non-decodable body bytes>"
                dbg = {
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "type": "request_prepared",
                    "endpoint": ENDPOINT,
                    "http_method": "POST",
                    "request_headers": dict(prepped.headers),
                    "request_body": body_text,
                    "mode": (ctx.get("fallback_mode") if ctx else "primary"),
                }
                if ctx:
                    dbg.update({k: v for k, v in ctx.items() if k in ("state", "storeId", "zipCode", "itemId", "fallback_mode")})
                debug_write(dbg)
            except Exception:
                pass
        t0 = time.perf_counter()
        r = session.send(prepped, timeout=(10, timeout_s), allow_redirects=False)
    except Exception as ex:
        if DEBUG_ENABLED:
            try:
                dbg = {
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "type": "request_exception",
                    "error": str(ex),
                    "endpoint": ENDPOINT,
                }
                if ctx:
                    dbg.update({k: v for k, v in ctx.items() if k in ("state", "storeId", "zipCode", "itemId", "fallback_mode")})
                debug_write(dbg)
            except Exception:
                pass
        return {"error": str(ex)}
    try:
        data = r.json()
    except Exception:
        # Non-JSON response (often a bot manager/HTML block). Capture full text (not truncated).
        data = {
            "http_status": r.status_code,
            "content_type": r.headers.get("content-type", ""),
            "text": r.text
        }
    if r.status_code != 200:
        data.setdefault("http_status", r.status_code)
    if DEBUG_ENABLED:
        try:
            dbg = {
                "ts": datetime.now(timezone.utc).isoformat(),
                "type": "response",
                "http_status": r.status_code,
                "content_type": r.headers.get("content-type", ""),
                "duration_ms": int((time.perf_counter() - t0) * 1000),
                "response_headers": dict(r.headers),
                "response_body": r.text,
            }
            if ctx:
                dbg.update({k: v for k, v in ctx.items() if k in ("state", "storeId", "zipCode", "itemId", "fallback_mode")})
            debug_write(dbg)
        except Exception:
            pass
    return data


def looks_blocked(data: Dict[str, Any]) -> bool:
    """Heuristic to detect bot-manager/blocked responses."""
    if not isinstance(data, dict):
        return True
    status = data.get("http_status")
    if status in (206, 401, 403, 429):
        return True
    # GraphQL error-shaped payloads with no product
    if isinstance(data.get("data"), dict) and (
        data["data"].get("GenericError") is not None
        or data.get("error")  # some backends return "error" instead of "errors"
    ):
        return True
    if data.get("errors"):
        return True
    ct = str(data.get("content_type", "")).lower()
    if "text/html" in ct:
        return True
    txt = str(data.get("text", "") or "")
    bad_markers = ("access denied", "akamai", "perimeterx", "request blocked", "not authorized")
    return any(m in txt.lower() for m in bad_markers)


def headers_curl_like(item_id: str) -> Dict[str, str]:
    h = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9",
        "content-type": "application/json",
        "dnt": "1",
        "origin": "https://www.homedepot.com",
        "priority": "u=1, i",
        "referer": f"https://www.homedepot.com/p/{item_id}",
        "sec-ch-ua": "\"Google Chrome\";v=\"141\", \"Not?A_Brand\";v=\"8\", \"Chromium\";v=\"141\"",
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": "\"macOS\"",
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": browser_identity.DESKTOP_USER_AGENT,
        "x-current-url": f"/p/{item_id}",
        "x-debug": "false",
        "x-thd-customer-token": HARD_CODED_EXTRA_HEADERS.get("x-thd-customer-token", ""),
    }
    if DEFAULT_X_API_COOKIES:
        h["x-api-cookies"] = DEFAULT_X_API_COOKIES
    if DEFAULT_X_CUSTOMER_ROLE:
        h["x-customer-role"] = DEFAULT_X_CUSTOMER_ROLE
    if DEFAULT_X_CUSTOMER_TYPE:
        h["x-customer-type"] = DEFAULT_X_CUSTOMER_TYPE
    if DEFAULT_X_EXPERIENCE_NAME:
        h["x-experience-name"] = DEFAULT_X_EXPERIENCE_NAME
    if DEFAULT_X_HD_DC:
        h["x-hd-dc"] = DEFAULT_X_HD_DC
    if DEFAULT_X_SEGMENT_ID:
        h["x-segment-id"] = DEFAULT_X_SEGMENT_ID
    if DEFAULT_X_SVOC_ID:
        h["x-svoc-id"] = DEFAULT_X_SVOC_ID
    if DEFAULT_X_USER_ID:
        h["x-user-id"] = DEFAULT_X_USER_ID
    h["x-cloud-trace-context"] = f"{uuid.uuid4().hex}/{random.randint(1, 2**32-1)};o=1"
    h["x-parent-trace-id"] = f"{uuid.uuid4().hex}/{random.randint(1, 2**64-1)}"
    h["cookie"] = HARD_CODED_COOKIES or COOKIES_MINIMAL
    return h


def curl_exec(item_id: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    svoc_id = DEFAULT_X_SVOC_ID or (LOYALTY_MEMBERSHIP_INPUT or {}).get("svocID", "")
    cmd = [
        "curl", "-sS", "--http2",
        "-X", "POST",
        ENDPOINT,
        "-H", "accept: */*",
        "-H", "content-type: application/json",
        "-H", f"x-current-url: /p/{item_id}",
        "-H", f"x-thd-customer-token: {HARD_CODED_EXTRA_HEADERS.get('x-thd-customer-token', '')}",
        "-H", "origin: https://www.homedepot.com",
        "-H", f"cookie: {HARD_CODED_COOKIES or COOKIES_MINIMAL}",
        "--data-binary", json.dumps(payload),
    ]
    if DEFAULT_X_CUSTOMER_ROLE:
        cmd.extend(["-H", f"x-customer-role: {DEFAULT_X_CUSTOMER_ROLE}"])
    if DEFAULT_X_CUSTOMER_TYPE:
        cmd.extend(["-H", f"x-customer-type: {DEFAULT_X_CUSTOMER_TYPE}"])
    if DEFAULT_X_EXPERIENCE_NAME:
        cmd.extend(["-H", f"x-experience-name: {DEFAULT_X_EXPERIENCE_NAME}"])
    if DEFAULT_X_SEGMENT_ID:
        cmd.extend(["-H", f"x-segment-id: {DEFAULT_X_SEGMENT_ID}"])
    if svoc_id:
        cmd.extend(["-H", f"x-svoc-id: {svoc_id}"])
    if DEFAULT_X_USER_ID:
        cmd.extend(["-H", f"x-user-id: {DEFAULT_X_USER_ID}"])
    if DEFAULT_X_API_COOKIES:
        cmd.extend(["-H", f"x-api-cookies: {DEFAULT_X_API_COOKIES}"])
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
        if DEBUG_ENABLED:
            debug_write({
                "ts": datetime.now(timezone.utc).isoformat(),
                "type": "curl_exec",
                "itemId": item_id,
                "endpoint": ENDPOINT,
                "http_status": out.returncode,
                "text": "curl executed",
                "response_body": out.stdout,
            })
        return json.loads(out.stdout) if out.stdout.strip().startswith("{") else {"text": out.stdout, "stderr": out.stderr}
    except Exception as ex:
        if DEBUG_ENABLED:
            debug_write({"ts": datetime.now(timezone.utc).isoformat(), "type": "curl_error", "itemId": item_id, "error": str(ex)})
        return {"error": str(ex)}


def worker(
    item_id: str,
    state_key: str,
    store: Dict[str, Any],
    base_headers: Dict[str, str],
    timeout_s: float,
    retries: int,
    backoff: float,
    poolsize: int,
    jitter: Optional[float] = None,
) -> Dict[str, Any]:
    headers = dict(base_headers)
    payload = build_payload(item_id, str(store["storeId"]), str(store["zipCode"]))
    sess = get_thread_session(poolsize=poolsize, retries=retries, backoff=backoff)
    try:
        if jitter:
            time.sleep(random.uniform(0, jitter))
        # Debug: log request details (shrink for log)
        if DEBUG_ENABLED:
            try:
                debug_write({
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "type": "request",
                    "endpoint": ENDPOINT,
                    "state": state_key,
                    "storeId": store.get("storeId"),
                    "zipCode": store.get("zipCode"),
                    "itemId": item_id,
                    "text": "Preparing full request; headers/body will be logged in a 'request_prepared' entry."
                })
            except Exception:
                pass
        ctx = {"state": state_key, "storeId": store.get("storeId"), "zipCode": store.get("zipCode"), "itemId": item_id, "fallback_mode": "primary"}
        resp = do_request(sess, headers, payload, timeout_s, ctx=ctx)
        # Fallback cookie modes if blocked
        try:
            blocked = looks_blocked(resp) or not bool((resp.get("data") or {}).get("product"))
        except Exception:
            blocked = True
        if blocked:
            for mode in ("curl", "heavy", "minimal", "none"):
                if mode == "curl":
                    alt_headers = headers_curl_like(item_id)
                else:
                    alt_headers = default_headers(cookie_mode=mode)
                    # Make the request look like it's coming from the product page
                    alt_headers["x-current-url"] = f"/p/{item_id}"
                    alt_headers["referer"] = f"https://www.homedepot.com/p/{item_id}"
                if alt_headers == headers:
                    continue
                if DEBUG_ENABLED:
                    try:
                        debug_write({
                            "ts": datetime.now(timezone.utc).isoformat(),
                            "type": "fallback",
                            "state": state_key,
                            "storeId": store.get("storeId"),
                            "itemId": item_id,
                            "endpoint": ENDPOINT,
                            "fallback_mode": mode,
                            "content_type": resp.get("content_type") if isinstance(resp, dict) else "",
                            "http_status": resp.get("http_status") if isinstance(resp, dict) else "",
                            "text": (resp.get("text") if isinstance(resp, dict) else "")[:200],
                        })
                    except Exception:
                        pass
                if jitter:
                    time.sleep(random.uniform(0, jitter))
                ctx2 = dict(ctx)
                ctx2["fallback_mode"] = mode
                resp2 = do_request(sess, alt_headers, payload, timeout_s, ctx=ctx2)
                if not looks_blocked(resp2) and bool((resp2.get("data") or {}).get("product")):
                    resp = resp2
                    break

        # Last-resort: external curl if still blocked/no product
        try:
            blocked2 = looks_blocked(resp) or not bool((resp.get("data") or {}).get("product"))
        except Exception:
            blocked2 = True
        if blocked2:
            if DEBUG_ENABLED:
                debug_write({
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "type": "fallback",
                    "state": state_key,
                    "storeId": store.get("storeId"),
                    "itemId": item_id,
                    "endpoint": ENDPOINT,
                    "text": "[i] Trying curl fallback (HTTP/2, compressed)...",
                })
            resp3 = curl_exec(item_id, payload)
            if not looks_blocked(resp3) and bool((resp3.get("data") or {}).get("product")):
                resp = resp3

        rec = normalize_record(state_key, store, item_id, resp if isinstance(resp, dict) else {})
        return rec
    except Exception as e:
        if DEBUG_ENABLED:
            try:
                debug_write({
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "type": "worker_exception",
                    "error": str(e),
                    "state": state_key,
                    "storeId": store.get("storeId"),
                    "zipCode": store.get("zipCode"),
                    "itemId": item_id,
                })
            except Exception:
                pass
        return {
            "itemId": str(item_id),
            "brandName": "N/A",
            "productLabel": "N/A",
            "itemUrl": f"https://www.homedepot.com/p/{item_id}",
            "imageUrl": None,
            "upc": "N/A",
            "storeId": str(store.get("storeId")),
            "storeZipCode": str(store.get("zipCode")),
            "value": "N/A",
            "dollarOff": "N/A",
            "percentageOff": "N/A",
            "clearanceValue": "N/A",
            "inStoreStock": "N/A",
            "AisleBay": {"Aisle": "N/A", "Bay": "N/A", "Location Description": "N/A"}
        }


def main():
    ap = argparse.ArgumentParser(description="Scan Home Depot PIP GraphQL for item pricing/clearance/inventory by store(s).")
    ap.add_argument("--item", required=True, help="Item ID (e.g., 319591421)")
    ap.add_argument("--store", help="Single storeId to scan (must exist in stores file)")
    ap.add_argument("--state", help="Two-letter state key present in stores_by_state.json (e.g., NY)")
    ap.add_argument("--scanall", action="store_true", help="Scan all stores in the stores_by_state.json")
    ap.add_argument("--stores-file", default=DEFAULT_STORES_FILE, help=f"Path to stores_by_state.json (default: {DEFAULT_STORES_FILE})")
    ap.add_argument("--output", default=DEFAULT_OUTPUT, help=f"Output JSONL file (default: {DEFAULT_OUTPUT})")
    ap.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help=f"Max concurrent workers (default: {DEFAULT_WORKERS})")
    ap.add_argument("--jitter", type=float, default=0.0, help="Random sleep up to N seconds before each request (per worker)")
    ap.add_argument("--debug", action="store_true", help="Enable debug logging of all requests/responses to a .log file (also echoed to stderr)")
    ap.add_argument("--timeout", type=float, default=60.0, help="Per-request timeout in seconds (default: 60)")
    ap.add_argument("--retries", type=int, default=3, help="Total retries for read/connect/status (default: 3)")
    ap.add_argument("--backoff", type=float, default=0.5, help="Retry backoff factor (default: 0.5)")
    ap.add_argument("--poolsize", type=int, default=None, help="HTTP connection pool size (defaults to workers)")
    ap.add_argument("--cookie-mode",
                    choices=["curl", "heavy", "minimal", "none"],
                    default="curl",
                    help="Header/cookie profile to use for the primary request.")
    args = ap.parse_args()

    # Initialize debug logging (clears/creates the file)
    if args.debug:
        debug_path = os.path.splitext(os.path.abspath(args.output))[0] + ".log"
        set_debug(debug_path)
        logger.info("Debug logging enabled → %s", debug_path)

    # Load stores
    stores_by_state = load_stores(args.stores_file)

    # Prepare targets
    targets = list(iter_targets(stores_by_state, args.store, args.state, args.scanall))
    if not targets:
        logger.warning("No targets resolved. Nothing to do.")
        return 1

    # Headers
    if args.cookie_mode == "curl":
        base_headers = headers_curl_like(args.item)
    else:
        base_headers = default_headers(cookie_mode=args.cookie_mode)
        base_headers["x-current-url"] = f"/p/{args.item}"
        base_headers["referer"] = f"https://www.homedepot.com/p/{args.item}"

    # Run
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    total = len(targets)
    poolsize = args.poolsize if args.poolsize and args.poolsize > 0 else max(32, args.workers)
    logger.info("Scanning %d target(s) → %s  (workers=%d, cookie_mode=%s)", total, args.output, args.workers, args.cookie_mode)

    with open(args.output, "a", encoding="utf-8") as out:
        with cf.ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
            futures = []
            for state_key, store in targets:
                futures.append(ex.submit(
                    worker,
                    args.item,
                    state_key,
                    store,
                    base_headers,
                    args.timeout,
                    args.retries,
                    args.backoff,
                    poolsize,
                    args.jitter if args.jitter and args.jitter > 0 else None
                ))
            done = 0
            for fut in cf.as_completed(futures):
                rec = fut.result()
                out.write(json.dumps(rec, ensure_ascii=False) + "\n")
                done += 1
                if done % 10 == 0 or done == total:
                    logger.info("[%d/%d] written", done, total)

    logger.info("Done.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
