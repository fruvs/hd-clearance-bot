#!/usr/bin/env python3
"""
Home Depot GraphQL item search fetcher (curl over HTTP/2).

Direct API requests run without a Cookie header by default. Explicit cookies are
available for debugging, but stale browser cookies can trigger 206 GenericError
responses.

If you get 206 GenericError consistently:
1. Your IP may be rate-limited by Akamai - wait 1-2 hours or use a different network
2. Try using proxies: --proxies-file proxies.txt
3. Test with manual browser cookies via --cookie/--cookie-file, or force a refresh

Usage examples:
  # Default API request without browser cookies
  python3 itemsearchworking.py --item 335070394 --state ny

  # With manual cookie from command line (get from browser DevTools)
  python3 itemsearchworking.py --item 335070394 --state ny --cookie "your_cookie_string"

  # With cookie from file
  python3 itemsearchworking.py --item 335070394 --state ny --cookie-file ~/hd_cookies.txt

  # Force browser cookie refresh for debugging
  python3 itemsearchworking.py --item 335070394 --state ny --refresh-cookies
"""

import argparse
import json
import browser_identity
import shutil
import subprocess
import sys
import uuid
import random
import heapq
from typing import Dict, Tuple
import os
from pathlib import Path
import concurrent.futures
import threading

import time
import datetime
import traceback
import re
import logging
from contextlib import contextmanager

from hd_headers import HD_API_BASE

logger = logging.getLogger("hd.itemsearch")

ITEMSEARCH_PROXY_STATE_PATH = Path(__file__).with_name("itemsearch_proxy_state.json")
ITEMSEARCH_PROXY_STATE_RETENTION_SECS = int(os.getenv("HD_ITEMSEARCH_PROXY_STATE_RETENTION_SECS", "21600"))


@contextmanager
def _locked_proxy_state_file(path: Path):
    lock_path = path.with_suffix(path.suffix + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_fh = lock_path.open("a+", encoding="utf-8")
    try:
        try:
            import fcntl

            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        except Exception:
            logger.exception("Failed acquiring shared proxy state lock at %s", lock_path)
        yield
    finally:
        try:
            import fcntl

            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass
        lock_fh.close()


def _is_transient_browser_scan_error(message: str | None) -> bool:
    lowered = (message or "").lower()
    return any(
        marker in lowered
        for marker in (
            "typeerror: failed to fetch",
            "failed to fetch",
            "net::err_connection_closed",
            "net::err_connection_reset",
            "net::err_connection_timed_out",
            "net::err_tunnel_connection_failed",
            "net::err_proxy_connection_failed",
            "proxyerror",
            "read timeout",
            "timed out receiving message from renderer",
            "timed out after",
        )
    )


def _normalize_proxy_key(proxy: str | None) -> str:
    return str(proxy or "").strip()


def _load_proxy_state_file(path: Path) -> dict[str, dict]:
    try:
        with _locked_proxy_state_file(path):
            if not path.exists():
                return {}
            raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return {}
        now = time.time()
        state: dict[str, dict] = {}
        changed = False
        for proxy, meta in raw.items():
            normalized_proxy = _normalize_proxy_key(proxy)
            if not normalized_proxy or not isinstance(meta, dict):
                changed = True
                continue
            normalized_meta = dict(meta)
            updated_at = float(normalized_meta.get("updated_at") or 0)
            cooldown_until = float(normalized_meta.get("cooldown_until") or 0)
            if updated_at and (now - updated_at) > ITEMSEARCH_PROXY_STATE_RETENTION_SECS and cooldown_until <= now:
                changed = True
                continue
            state[normalized_proxy] = normalized_meta
        if changed:
            _save_proxy_state_file(path, state)
        return state
    except Exception:
        logger.exception("Failed reading shared proxy state from %s", path)
        return {}


def _save_proxy_state_file(path: Path, state: dict[str, dict]) -> None:
    try:
        payload = json.dumps(state, indent=2, sort_keys=True)
        tmp_path = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
        with _locked_proxy_state_file(path):
            with tmp_path.open("w", encoding="utf-8") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, path)
    except Exception:
        logger.exception("Failed writing shared proxy state to %s", path)
        try:
            if "tmp_path" in locals():
                tmp_path.unlink(missing_ok=True)
        except Exception:
            pass

# ---------- CONFIGURABLE DEFAULTS ----------
# NOTE: www.homedepot.com often requires valid session credentials to avoid
# Akamai blocking. Provide HD_COOKIE / HD_X_THD_CUSTOMER_TOKEN, pass CLI values,
# or allow hd_cookie_fetcher to refresh cookies. Do not hard-code credentials.
DEFAULT_COOKIE_STRING = os.getenv("HD_COOKIE", "")
DEFAULT_X_THD_CUSTOMER_TOKEN = os.getenv("HD_X_THD_CUSTOMER_TOKEN", "")

DEFAULT_SVOC_ID = os.getenv("HD_SVOC_ID", "")
DEFAULT_USER_ID = "068F460U"
DEFAULT_EXPERIENCE = os.getenv("HD_EXPERIENCE_PDP", "b2b-pip-desktop")
# Sourced from browser_identity so the UA, the sec-ch-ua client hints below and
# the TLS fingerprint curl_cffi presents all claim the same Chrome version.
DEFAULT_USER_AGENT = browser_identity.DESKTOP_USER_AGENT

# Use www.homedepot.com endpoint - more reliable than apionline
URL = f"{HD_API_BASE}?opname=productClientOnlyProduct"
AISLEBAY_URL = f"{HD_API_BASE}?opname=aislebay"
MEDIA_PRICE_INVENTORY_URL = f"{HD_API_BASE}?opname=mediaPriceInventory"

# ---------- STATIC GRAPHQL ----------
# Minimal query with only variables that are actually used
GRAPHQL_QUERY = """query productClientOnlyProduct($itemId: String!, $loyaltyMembershipInput: LoyaltyMembershipInput, $storeId: String, $isBrandPricingPolicyCompliant: Boolean, $zipCode: String) {
  product(
    itemId: $itemId
    loyaltyMembershipInput: $loyaltyMembershipInput
  ) {
    itemId
    identifiers {
      canonicalUrl
      brandName
      productLabel
      storeSkuNumber
      upc
      __typename
    }
    media {
      images {
        url
        type
        sizes
        __typename
      }
      __typename
    }
    pricing(
      storeId: $storeId
      isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant
    ) {
      value
      original
      clearance {
        value
        dollarOff
        percentageOff
        unitsClearancePrice
        __typename
      }
      __typename
    }
    fulfillment(storeId: $storeId, zipCode: $zipCode) {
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
              __typename
            }
            __typename
          }
          __typename
        }
        __typename
      }
      anchorStoreStatus
      anchorStoreStatusType
      onlineStoreStatus
      onlineStoreStatusType
      __typename
    }
    __typename
  }
}"""

# ---------- AISLEBAY GRAPHQL ----------
AISLEBAY_QUERY = """query AisleBayInformationModel($storeSkuIds: [String!], $storeId: String!, $isPrimary: String!) {
  ...AislebayDetails
}
fragment AislebayDetails on Query {
  aislebay(storeSkuIds: $storeSkuIds, storeId: $storeId, isPrimary: $isPrimary) {
    ...SearchReportDetails
    ...StoreSkusDetails
  }
}
fragment SearchReportDetails on AisleBayResponse {
  searchReport { storeId recordCount }
}
fragment StoreSkusDetails on AisleBayResponse {
  storeSkus {
    storeNumber
    storeSkuId
    aisleBayInfo {
      id
      primaryLocation
      signage { type }
      name
      invLocDesc
      invLocDescFriendly
      bay
      aisle
    }
  }
}"""

# ---------- MEDIA PRICE INVENTORY GRAPHQL ----------
MEDIA_PRICE_INVENTORY_QUERY = """query mediaPriceInventory($excludeInventory: Boolean = false, $isBrandPricingPolicyCompliant: Boolean!, $itemIds: [String!]!, $storeId: String!) {
  mediaPriceInventory(
    itemIds: $itemIds
    storeId: $storeId
    isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant
  ) {
    productDetailsList {
      itemId
      imageLocation
      onlineInventory @skip(if: $excludeInventory) {
        enableItem
        totalQuantity
        __typename
      }
      pricing(isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant) {
        alternate {
          unit {
            value
            caseUnitOfMeasure
            __typename
          }
          __typename
        }
        value
        unitOfMeasure
        original
        message
        mapAboveOriginalPrice
        mapDetail {
          percentageOff
          dollarOff
          mapPolicy
          mapOriginalPriceViolation
          mapSpecialPriceViolation
          __typename
        }
        __typename
      }
      storeInventory @skip(if: $excludeInventory) {
        enableItem
        totalQuantity
        __typename
      }
      __typename
    }
    __typename
  }
}"""

# ---------- STORE/ZIP HELPERS ----------
def load_stores_map(path: str) -> Dict[str, list]:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    # Normalize state keys to uppercase for lookups
    return {k.upper(): v for k, v in data.items()}

def _normalize_store_id(store_id: str | int | None) -> str:
    raw = str(store_id or "").strip()
    if not raw:
        return ""
    if raw.isdigit():
        return raw.lstrip("0") or "0"
    return raw

def resolve_storeid_to_zip(stores_map: Dict[str, list], store_id: str) -> Tuple[str, str]:
    """Return (storeId, zipCode) for the first match of store_id across all states."""
    sid = str(store_id)
    normalized_sid = _normalize_store_id(store_id)
    for _state, entries in stores_map.items():
        for e in entries:
            entry_store_id = str(e.get("storeId"))
            if entry_store_id == sid or _normalize_store_id(entry_store_id) == normalized_sid:
                return entry_store_id, str(e.get("zipCode"))
    raise ValueError(f"StoreId {store_id} not found in stores file.")

def iter_state_pairs(stores_map: Dict[str, list], state_code: str):
    """Yield (storeId, zipCode) for every store in the given state (case-insensitive)."""
    key = state_code.upper()
    if key not in stores_map:
        raise ValueError(f"State {state_code} not found in stores file.")
    for e in stores_map[key]:
        yield str(e.get("storeId")), str(e.get("zipCode"))

def iter_all_pairs(stores_map: Dict[str, list]):
    """Yield (storeId, zipCode) for every store in all states."""
    for _state, entries in stores_map.items():
        for e in entries:
            yield str(e.get("storeId")), str(e.get("zipCode"))


def load_store_zip_pairs_file(path: str) -> list[tuple[str, str]]:
    """Load a JSON list of failed store/zip pairs for a targeted retry."""
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception as exc:
        raise ValueError(f"Could not read pairs file {path}: {exc}") from exc

    if isinstance(raw, dict):
        raw = raw.get("failed_pairs") or raw.get("pairs") or raw.get("store_zip_pairs")
    if not isinstance(raw, list):
        raise ValueError("Pairs file must contain a JSON list or an object with failed_pairs/pairs")

    pairs: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for entry in raw:
        store_id = None
        zip_code = None
        if isinstance(entry, dict):
            store_id = entry.get("storeId") or entry.get("store_id") or entry.get("store")
            zip_code = entry.get("zipCode") or entry.get("zip_code") or entry.get("zip")
        elif isinstance(entry, (list, tuple)) and len(entry) >= 2:
            store_id, zip_code = entry[0], entry[1]
        store_id = str(store_id or "").strip()
        zip_code = str(zip_code or "").strip()
        if not store_id or not zip_code:
            continue
        key = (store_id, zip_code)
        if key in seen:
            continue
        seen.add(key)
        pairs.append(key)
    if not pairs:
        raise ValueError(f"Pairs file {path} did not contain any usable store/zip pairs")
    return pairs


def _pair_dicts(pairs: list) -> list[dict]:
    out = []
    for pair in pairs or []:
        if len(pair) >= 3:
            _, store_id, zip_code = pair[0], pair[1], pair[2]
        else:
            store_id, zip_code = pair[0], pair[1]
        out.append({"storeId": str(store_id), "zipCode": str(zip_code)})
    return out


def _write_json_artifact(path: str | None, payload: dict | list) -> None:
    if not path:
        return
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")


def write_scan_artifacts(
    *,
    args,
    mode: str,
    started_at: float,
    pairs: list[tuple[str, str]],
    written_count: int,
    failed_pairs: list,
) -> None:
    failed_pair_dicts = _pair_dicts(failed_pairs)
    now = time.time()
    summary = {
        "mode": mode,
        "itemId": str(args.item_id),
        "outFile": str(args.out_file),
        "totalPairs": len(pairs),
        "successfulPairs": int(written_count),
        "failedPairs": len(failed_pair_dicts),
        "durationSecs": round(now - started_at, 3),
        "usedBrowser": bool(getattr(args, "use_browser", False)),
        "usedImpersonate": bool(getattr(args, "use_impersonate", False)),
        "pairsFile": str(getattr(args, "pairs_file", "") or ""),
        "generatedAt": datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds").replace("+00:00", "Z"),
    }
    _write_json_artifact(getattr(args, "summary_out", None), summary)
    _write_json_artifact(
        getattr(args, "failed_pairs_out", None),
        {"failed_pairs": failed_pair_dicts, **summary},
    )


def parse_product_to_record(body_text: str, store_id: str, zip_code: str, requested_item_id: str) -> dict | None:
    """Convert GraphQL response body to the requested output record format."""
    try:
        payload = json.loads(body_text)
    except Exception:
        return None

    product = ((payload or {}).get("data") or {}).get("product")
    if not product:
        return None

    # Basic identifiers
    item_id = product.get("itemId") or "N/A"
    idents = product.get("identifiers") or {}
    brand_name = idents.get("brandName") or "N/A"
    product_label = idents.get("productLabel") or "N/A"
    upc = idents.get("upc") or "N/A"

    # Default item URL, prefer canonicalUrl, then itemId, then requested_item_id
    canonical = idents.get("canonicalUrl")
    if canonical:
        item_url = f"https://www.homedepot.com{canonical}"
    elif item_id != "N/A":
        item_url = f"https://www.homedepot.com/p/{item_id}"
    else:
        item_url = f"https://www.homedepot.com/p/{requested_item_id}"

    rec = {
        "itemId": item_id,
        "brandName": brand_name,
        "productLabel": product_label,
        "itemUrl": item_url,
        "imageUrl": None,
        "upc": upc,
        "storeId": store_id,
        "storeZipCode": zip_code,
        "value": "N/A",
        "dollarOff": "N/A",
        "percentageOff": "N/A",
        "clearanceValue": "N/A",
        "inStoreStock": "N/A",
        "pickupFulfillable": "N/A",
        "AisleBay": {
            "Aisle": "N/A",
            "Bay": "N/A",
            "Location Description": "N/A",
        },
    }

    # Image (first image, largest size)
    images = (product.get("media") or {}).get("images") or []
    if images:
        url = images[0].get("url")
        if url:
            rec["imageUrl"] = url.replace("&lt;SIZE&gt;", "1000").replace("<SIZE>", "1000")

    # Pricing / Clearance
    pricing = product.get("pricing") or {}
    if pricing.get("value") is not None:
        rec["value"] = str(pricing.get("value"))

    clearance = pricing.get("clearance") or {}
    if clearance.get("dollarOff") is not None:
        rec["dollarOff"] = str(clearance.get("dollarOff"))
    if clearance.get("percentageOff") is not None:
        rec["percentageOff"] = str(clearance.get("percentageOff"))
    if clearance.get("value") is not None:
        rec["clearanceValue"] = str(clearance.get("value"))

    # In-store stock: sum pickup-related inventory quantities for this store.
    # (Exclude BOSS/ship-to-home; do not change how requests are sent, only what we save.)
    # NOTE: HD may provide a `quantity` even when pickup `fulfillable` is False.
    # We still count quantity for monitoring, and expose `pickupFulfillable` in the output.
    total_qty = 0
    qty_found = False
    fulfillment = product.get("fulfillment") or {}
    fulfillment_options = (fulfillment.get("fulfillmentOptions") or [])
    for option in fulfillment_options:
        # Only consider pickup inventory. HD sometimes uses different strings for pickup (e.g. "bopis", "pickupinstore").
        opt_type = (option.get("type") or "").lower()
        if not (opt_type == "pickup" or "pickup" in opt_type or opt_type == "bopis"):
            continue

        # Record whether HD marks pickup as fulfillable for this store/item.
        # NOTE: HD can return a concrete `quantity` even when `fulfillable` is False.
        # For clearance/in-store monitoring we still count quantity (store has units), but callers can inspect this flag.
        if rec.get("pickupFulfillable") == "N/A":
            rec["pickupFulfillable"] = option.get("fulfillable")

        for service in (option.get("services") or []):
            stype = (service.get("type") or "").lower()
            # Exclude BOSS (buy online ship to store) and STH (ship to home)
            if stype in {"boss", "sth"}:
                continue
            for loc in (service.get("locations") or []):
                # Only the requested store
                if str(loc.get("locationId")) != str(store_id):
                    continue
                inv = loc.get("inventory") or {}
                # Home Depot sometimes returns a concrete `quantity` while `isInStock` is false.
                # For pickup inventory, treat quantity as authoritative when the location is not marked out-of-stock.
                if inv.get("isOutOfStock"):
                    continue

                q = inv.get("quantity")
                if isinstance(q, (int, float, str)) and q is not None:
                    try:
                        total_qty += int(q)
                        qty_found = True
                    except Exception:
                        try:
                            total_qty += int(float(q))
                            qty_found = True
                        except Exception:
                            pass
    if qty_found:
        rec["inStoreStock"] = total_qty

    return rec


def parse_media_price_inventory_stock(body_text: str, requested_item_id: str) -> int | None:
    """Extract storeInventory.totalQuantity from mediaPriceInventory response."""
    try:
        payload = json.loads(body_text)
    except Exception:
        return None

    data = (payload or {}).get("data") or {}
    pdl = (data.get("mediaPriceInventory") or {}).get("productDetailsList") or []
    if not isinstance(pdl, list) or not pdl:
        return None

    req = str(requested_item_id)
    target = None
    for pd in pdl:
        if isinstance(pd, dict) and str(pd.get("itemId")) == req:
            target = pd
            break
    if target is None and len(pdl) == 1 and isinstance(pdl[0], dict):
        # Single-item request: HD occasionally echoes a slightly different itemId
        # (e.g. an OMS alias), so trusting the sole entry is safe. Never do this
        # for a batch -- mediaPriceInventory is called with up to MPI_CHUNK ids,
        # and picking pdl[0] there attributes one item's stock to another.
        target = pdl[0]
    if not isinstance(target, dict):
        return None

    store_inv = target.get("storeInventory") or {}
    if not isinstance(store_inv, dict):
        return None

    qty = store_inv.get("totalQuantity")
    if qty is None:
        return None
    try:
        return int(qty)
    except Exception:
        try:
            return int(float(qty))
        except Exception:
            return None


# ---------- PRICING HELPER FOR MEDIA PRICE INVENTORY ----------
def parse_media_price_inventory_pricing(body_text: str, requested_item_id: str) -> dict:
    """Extract pricing fields from mediaPriceInventory response.

    Returns a dict with any of these keys when available:
      - value (current price)
      - original (original/was price)
      - dollarOff
      - percentageOff

    Note: mediaPriceInventory does not always expose a dedicated 'clearanceValue';
    when mapDetail is present we derive it when possible.
    """
    out: dict = {}
    try:
        payload = json.loads(body_text)
    except Exception:
        return out

    data = (payload or {}).get("data") or {}
    pdl = (data.get("mediaPriceInventory") or {}).get("productDetailsList") or []
    if not isinstance(pdl, list) or not pdl:
        return out

    req = str(requested_item_id)
    target = None
    for pd in pdl:
        if isinstance(pd, dict) and str(pd.get("itemId")) == req:
            target = pd
            break
    if target is None and len(pdl) == 1 and isinstance(pdl[0], dict):
        # Single-item request: HD occasionally echoes a slightly different itemId
        # (e.g. an OMS alias), so trusting the sole entry is safe. Never do this
        # for a batch -- mediaPriceInventory is called with up to MPI_CHUNK ids,
        # and picking pdl[0] there attributes one item's stock to another.
        target = pdl[0]
    if not isinstance(target, dict):
        return out

    pricing = target.get("pricing") or {}
    if isinstance(pricing, dict):
        if pricing.get("value") is not None:
            out["value"] = pricing.get("value")
        if pricing.get("original") is not None:
            out["original"] = pricing.get("original")

        map_detail = pricing.get("mapDetail") or {}
        if isinstance(map_detail, dict):
            if map_detail.get("dollarOff") is not None:
                out["dollarOff"] = map_detail.get("dollarOff")
            if map_detail.get("percentageOff") is not None:
                out["percentageOff"] = map_detail.get("percentageOff")

    return out


# ---------- AISLEBAY HELPERS ----------
def extract_store_sku(body_text: str) -> str:
    """Extract the product identifiers.storeSkuNumber from the product response body."""
    try:
        payload = json.loads(body_text)
        return (((payload.get("data") or {}).get("product") or {}).get("identifiers") or {}).get("storeSkuNumber") or ""
    except Exception:
        return ""

AISLEBAY_MAX_ATTEMPTS = max(1, int(os.getenv("AISLEBAY_MAX_ATTEMPTS", "3")))
AISLEBAY_RETRY_BASE_SECONDS = max(0.0, float(os.getenv("AISLEBAY_RETRY_BASE_SECONDS", "0.6")))


def classify_aislebay_response(body_text: str) -> str:
    """
    Tell a real answer apart from a degraded one.

    The aislebay endpoint intermittently answers HTTP 200 with ``data`` present
    and no ``errors``, but with ``storeSkus: []`` *and no ``searchReport`` key at
    all*. Measured against a SKU known to have aisle data, roughly half of
    identical requests came back that way. Every check we had -- HTTP status,
    ``errors``, ``is_graphql_ok`` -- reads that as success, so the parser emitted
    ``N/A`` and callers stored it as though the item genuinely had no location.

    ``searchReport`` is the tell. A genuine "this SKU has no aisle" answer still
    carries ``searchReport.recordCount == 0``; a degraded one omits the block
    entirely.

    Returns one of:
      ``"data"``      -- storeSkus populated, use it
      ``"empty"``     -- authoritative: this SKU has no aisle/bay at this store
      ``"degraded"``  -- retry; do not treat as an answer
      ``"invalid"``   -- unparseable or no aislebay node; retry
    """
    try:
        payload = json.loads(body_text)
    except Exception:
        return "invalid"
    if not isinstance(payload, dict) or payload.get("errors"):
        return "invalid"
    aislebay = (payload.get("data") or {}).get("aislebay")
    if not isinstance(aislebay, dict):
        return "invalid"
    if aislebay.get("storeSkus"):
        return "data"
    report = aislebay.get("searchReport")
    if isinstance(report, dict) and report.get("recordCount") is not None:
        return "empty"
    return "degraded"


def parse_aislebay_to_fields(body_text: str) -> dict:
    """Parse aislebay response and return {'Aisle': ..., 'Bay': ..., 'Location Description': ...} when available."""
    out = {"Aisle": "N/A", "Bay": "N/A", "Location Description": "N/A"}
    try:
        payload = json.loads(body_text)
    except Exception:
        return out
    aislebay = ((payload or {}).get("data") or {}).get("aislebay") or {}
    store_skus = aislebay.get("storeSkus") or []
    if not store_skus:
        return out
    info = (store_skus[0] or {}).get("aisleBayInfo") or {}
    if info.get("aisle"):
        out["Aisle"] = str(info.get("aisle"))
    if info.get("bay"):
        out["Bay"] = str(info.get("bay"))
    if info.get("invLocDescFriendly"):
        out["Location Description"] = str(info.get("invLocDescFriendly"))
    elif info.get("invLocDesc"):
        out["Location Description"] = str(info.get("invLocDesc"))
    return out

def apply_aislebay_to_record(rec: dict, body_text: str, outcome: str) -> dict:
    """
    Merge an aislebay response into ``rec['AisleBay']`` and record how we got it.

    ``Status`` is additive and always present, so downstream consumers can tell
    "this item genuinely has no aisle" (``none``) from "we never got an answer"
    (``unavailable``). Previously both collapsed to ``Aisle: "N/A"``, which is
    how roughly a quarter of scanned records ended up claiming no location.
    """
    if not isinstance(rec.get("AisleBay"), dict):
        rec["AisleBay"] = {"Aisle": "N/A", "Bay": "N/A", "Location Description": "N/A"}

    if outcome == "data":
        rec["AisleBay"].update(parse_aislebay_to_fields(body_text))
        rec["AisleBay"]["Status"] = "ok"
    elif outcome == "empty":
        rec["AisleBay"]["Status"] = "none"
    else:
        # Leave the N/A placeholders, but do not claim they are the answer.
        rec["AisleBay"]["Status"] = "unavailable"
    return rec


# ---------- GRAPHQL RESPONSE OK HELPER ----------
def is_graphql_ok(body_text: str) -> bool:
    """
    Return True only when the GraphQL response contains a valid product node
    and is not just an errors payload.
    """
    try:
        payload = json.loads(body_text)
    except Exception:
        return False
    if not isinstance(payload, dict):
        return False
    data = payload.get("data") or {}
    product = data.get("product")
    if not product:
        return False
    # If errors are present but product is missing, treat as failure.
    errors = payload.get("errors")
    if errors and not product:
        return False
    return True

# ---------- PROXY HELPERS ----------
def load_proxies(path: str) -> list:
    """
    Read proxies from a file, one per line. Lines starting with '#' are ignored.
    Supported formats (passed directly to curl --proxy):
      - http://host:port
      - http://user:pass@host:port
      - https://host:port            (only if your provider supports TLS-to-proxy)
      - https://user:pass@host:port  (only if your provider supports TLS-to-proxy)
      - socks5h://host:port
      - host:port (assumed http://)
      - host:port:user:pass (converted to http://user:pass@host:port)
    """
    proxies = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            if "://" in s:
                proxies.append(s)
                continue
            parts = s.split(":")
            if len(parts) == 4:
                host, port, user, password = parts
                # Most proxy providers expect an HTTP proxy here; HTTPS in the proxy URL means TLS to the proxy itself.
                proxy_str = f"http://{user}:{password}@{host}:{port}"
                proxies.append(proxy_str)
            elif len(parts) == 2:
                host, port = parts
                proxy_str = f"http://{host}:{port}"
                proxies.append(proxy_str)
            else:
                # Fallback: if no scheme, prepend http://
                if "://" not in s:
                    s = "http://" + s
                proxies.append(s)
    proxies = list(dict.fromkeys(proxies))
    random.shuffle(proxies)
    return proxies

# ---------- HELPERS ----------
def new_trace_headers() -> Dict[str, str]:
    trace_id = (uuid.uuid4().hex + uuid.uuid4().hex[:16])[:32]
    span_id = uuid.uuid4().hex[:16]
    return {
        "Traceparent": f"00-{trace_id}-{span_id}-01",
        "X-Cloud-Trace-Context": f"{trace_id}/{int(span_id,16)};o=1",
    }

# ----------- REDACTION AND STRUCTURED LOGGING HELPERS -----------
def _mask_value(val: str, keep=6) -> str:
    """Mask a sensitive header/cookie value for logs."""
    if not isinstance(val, str) or len(val) <= keep * 2:
        return "<redacted>"
    return f"{val[:keep]}...{val[-keep:]}"

def _redact_headers_for_log(headers: Dict[str, str], do_redact: bool) -> Dict[str, str]:
    if not do_redact:
        return dict(headers)
    redacted = {}
    for k, v in headers.items():
        lk = k.lower()
        if lk in ("cookie", "x-thd-customer-token", "authorization", "x-api-cookies"):
            redacted[k] = _mask_value(v)
        else:
            redacted[k] = v
    return redacted

def _fmt_json_for_log(obj) -> str:
    try:
        return json.dumps(obj, indent=2, ensure_ascii=False)
    except Exception:
        try:
            return json.dumps(obj, ensure_ascii=False)
        except Exception:
            return str(obj)

def _fmt_json_for_log_trunc(obj, max_chars: int = 8000) -> str:
    """Pretty-print JSON for logs, truncating very large payloads to keep debug.log readable."""
    s = _fmt_json_for_log(obj)
    if not isinstance(s, str):
        s = str(s)
    if max_chars is not None and max_chars > 0 and len(s) > max_chars:
        return s[:max_chars] + "\n<TRUNCATED: {} chars total>".format(len(s))
    return s


def _redact_text_for_log(text: str, do_redact: bool) -> str:
    if not do_redact or not isinstance(text, str):
        return text if isinstance(text, str) else str(text)
    # Mask Cookie and X-Thd-Customer-Token values in any raw trace or blobs
    patterns = [
        (r'(?im)^(Cookie:\s*)(.+)$', 1, 2),
        (r'(?im)^(Set-Cookie:\s*)(.+)$', 1, 2),
        (r'(?im)^(X-?Thd-?Customer-?Token:\s*)(.+)$', 1, 2),
        (r'(?im)^(x-api-cookies:\s*)(.+)$', 1, 2),
        (r'(?im)^([0-9a-f]{4}:\s*set-cookie:\s*)(.+)$', 1, 2),
        (r'(?im)("Cookie"\s*:\s*")(.*?)(")', 1, 2),  # JSON-style
        (r'(?im)("X-?Thd-?Customer-?Token"\s*:\s*")(.*?)(")', 1, 2),
    ]
    out = text
    for pat, g1, g2 in patterns:
        # Bind the group indices as defaults rather than closing over the loop
        # variables. re.sub consumes repl within this iteration so late binding
        # happens to be harmless today, but this function decides whether
        # cookies reach the logs -- it should be correct by construction, not
        # by luck about evaluation order.
        def repl(m, g1=g1, g2=g2):
            prefix = m.group(g1)
            sensitive = m.group(g2)
            if "set-cookie" in prefix.lower():
                cookie_name = str(sensitive).split("=", 1)[0].strip() or "cookie"
                masked = f"{cookie_name}=<redacted>"
            else:
                masked = "<redacted>"
            if m.lastindex and m.lastindex >= g2 + 1 and m.group(g2 + 1) == '"':
                return f'{prefix}{masked}"'
            return f'{prefix}{masked}'
        out = re.sub(pat, repl, out)
    curl_header_patterns = [
        r'(?i)(-H\s+cookie:\s*)(.*?)(?=\s+-H\s+|$)',
        r'(?i)(-H\s+x-thd-customer-token:\s*)(.*?)(?=\s+-H\s+|$)',
        r'(?i)(-H\s+x-api-cookies:\s*)(.*?)(?=\s+-H\s+|$)',
        r'(?i)(--proxy\s+)(\S+)',
    ]
    for pat in curl_header_patterns:
        out = re.sub(
            pat,
            lambda m: f"{m.group(1)}<redacted>",
            out,
        )
    return out

def _parse_browser_product(product: dict, store_id: str, zip_code: str, requested_item_id: str) -> dict | None:
    """Convert browser API product response to record format.

    The browser API returns inventory under 'boss' service type for pickup fulfillment,
    so we need to look for quantity there (different from curl API response structure).
    """
    if not product:
        return None

    # Basic identifiers
    item_id = product.get("itemId") or "N/A"
    idents = product.get("identifiers") or {}
    brand_name = idents.get("brandName") or "N/A"
    product_label = idents.get("productLabel") or "N/A"
    upc = idents.get("upc") or "N/A"

    # Build item URL
    canonical = idents.get("canonicalUrl")
    if canonical:
        item_url = f"https://www.homedepot.com{canonical}"
    elif item_id != "N/A":
        item_url = f"https://www.homedepot.com/p/{item_id}"
    else:
        item_url = f"https://www.homedepot.com/p/{requested_item_id}"

    rec = {
        "itemId": item_id,
        "brandName": brand_name,
        "productLabel": product_label,
        "itemUrl": item_url,
        "imageUrl": None,
        "upc": upc,
        "storeId": store_id,
        "storeZipCode": zip_code,
        "value": "N/A",
        "dollarOff": "N/A",
        "percentageOff": "N/A",
        "clearanceValue": "N/A",
        "inStoreStock": "N/A",
        "pickupFulfillable": "N/A",
        "AisleBay": {"Aisle": "N/A", "Bay": "N/A", "Location Description": "N/A"},
    }

    # Image
    images = (product.get("media") or {}).get("images") or []
    if images:
        url = images[0].get("url")
        if url:
            rec["imageUrl"] = url.replace("&lt;SIZE&gt;", "1000").replace("<SIZE>", "1000")

    # Pricing
    pricing = product.get("pricing") or {}
    if pricing.get("value") is not None:
        rec["value"] = str(pricing.get("value"))

    clearance = pricing.get("clearance") or {}
    if clearance.get("dollarOff") is not None:
        rec["dollarOff"] = str(clearance.get("dollarOff"))
    if clearance.get("percentageOff") is not None:
        rec["percentageOff"] = str(clearance.get("percentageOff"))
    if clearance.get("value") is not None:
        rec["clearanceValue"] = str(clearance.get("value"))

    # In-store stock - look for 'bopis' (buy online pickup in store) service under pickup fulfillment
    # This gives the actual per-store inventory quantity
    total_qty = 0
    qty_found = False
    fulfillment = product.get("fulfillment") or {}
    fulfillment_options = fulfillment.get("fulfillmentOptions") or []

    for option in fulfillment_options:
        opt_type = (option.get("type") or "").lower()
        if opt_type != "pickup":
            continue

        if rec.get("pickupFulfillable") == "N/A":
            rec["pickupFulfillable"] = option.get("fulfillable")

        for service in (option.get("services") or []):
            # Look for 'bopis' (buy online pickup in store) - this has the real per-store inventory
            stype = (service.get("type") or "").lower()
            if stype != "bopis":
                continue

            for loc in (service.get("locations") or []):
                loc_id = str(loc.get("locationId", ""))
                if loc_id != str(store_id):
                    continue

                inv = loc.get("inventory") or {}
                if inv.get("isOutOfStock"):
                    continue

                q = inv.get("quantity")
                if q is not None:
                    try:
                        total_qty += int(q)
                        qty_found = True
                    except (ValueError, TypeError):
                        pass

    if qty_found:
        rec["inStoreStock"] = total_qty

    return rec


def _log_http_exchange(
    dbg, *,
    phase: str,
    url: str,
    store_id: str = None,
    zip_code: str = None,
    attempt: int = None,
    proxy: str = None,
    headers: Dict[str, str] = None,
    payload_obj: dict = None,
    curl_cmd: str = None,
    status: int = None,
    elapsed_ms: float = None,
    resp_head: str = None,
    resp_body: str = None,
    req_body_raw: str = None,
    resp_body_raw: str = None,
    redact: bool = False,
):
    ts = datetime.datetime.now(datetime.UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    dbg(f"[{ts}] [{phase}] url={url} store={store_id} zip={zip_code} attempt={attempt} proxy={proxy or 'DIRECT'}")
    if headers is not None:
        dbg(f"[{phase}] headers={_fmt_json_for_log(_redact_headers_for_log(headers, redact))}")
    if payload_obj is not None:
        dbg(f"[{phase}] payload-pretty={_fmt_json_for_log(payload_obj)}")
    if req_body_raw is not None:
        dbg(f"[{phase}] request-body-raw:\n{_redact_text_for_log(req_body_raw, redact)}")
    if curl_cmd:
        dbg(f"[{phase}] curl={_redact_text_for_log(curl_cmd, redact)}")
    if status is not None:
        dbg(f"[{phase}] status={status} elapsed_ms={elapsed_ms:.1f}")
    if resp_head is not None:
        dbg(f"[{phase}] response-headers:\n{_redact_text_for_log(resp_head, redact)}")
    if resp_body_raw is not None:
        dbg(f"[{phase}] response-body-raw:\n{_redact_text_for_log(resp_body_raw, redact)}")
    if resp_body is not None:
        dbg(f"[{phase}] response-body-pretty:\n{resp_body}")

# ---------- CURL_CFFI (curl-impersonate) SUPPORT ----------
# curl_cffi provides TLS fingerprint impersonation matching Chrome
# This allows browser cookies to work with fast parallel HTTP requests

_curl_cffi_available = None

def check_curl_cffi():
    """Check if curl_cffi is available."""
    global _curl_cffi_available
    if _curl_cffi_available is None:
        try:
            from curl_cffi import requests as cffi_requests  # noqa: F401  -- availability probe, not a use
            _curl_cffi_available = True
        except ImportError:
            _curl_cffi_available = False
    return _curl_cffi_available


def run_curl_cffi(
    url: str,
    headers: Dict[str, str],
    payload_obj: dict,
    proxy: str = None,
    timeout: int = 20,
) -> Tuple[int, str, float]:
    """
    Make HTTP request using curl_cffi with Chrome impersonation.
    Returns (status_code, response_body, elapsed_seconds)
    """
    from curl_cffi import requests as cffi_requests

    t0 = time.monotonic()
    try:
        resp = cffi_requests.post(
            url,
            headers=headers,
            json=payload_obj,
            impersonate="chrome",  # Use Chrome TLS fingerprint
            proxies={"https": proxy, "http": proxy} if proxy else None,
            timeout=timeout,
        )
        elapsed = time.monotonic() - t0
        return resp.status_code, resp.text, elapsed
    except Exception as e:
        elapsed = time.monotonic() - t0
        return 0, str(e), elapsed


def build_headers(
    experience_name: str,
    user_agent: str,
    cookie_str: str = None,
    x_thd_customer_token: str = None,
) -> Dict[str, str]:
    """
    Build headers for Home Depot GraphQL requests.

    Uses desktop Chrome headers which work more reliably than mobile.
    Key differences from mobile approach:
    - Uses www.homedepot.com endpoint (same-origin)
    - Includes sec-ch-ua and sec-fetch-* headers
    - Uses B2B customer type headers
    - Includes session cookies and auth tokens
    """
    # Build base headers - use Chrome 144 (latest working version)
    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9",
        "content-type": "application/json",
        "dnt": "1",
        "origin": "https://www.homedepot.com",
        "referer": "https://www.homedepot.com/",
        **browser_identity.client_hint_headers(),
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": user_agent,
        "x-customer-role": "ADMIN",
        "x-customer-type": "B2B",
        "x-debug": "false",
        "x-experience-name": experience_name,
        "x-hd-dc": "beta",  # Critical: use beta, not origin
        "priority": "u=1, i",
    }

    # Add session cookies if provided
    if cookie_str:
        headers["cookie"] = cookie_str

    # Add customer token if provided
    if x_thd_customer_token:
        headers["x-thd-customer-token"] = x_thd_customer_token

    return headers

def build_variables(item_id: str, store_id: str, zip_code: str, svoc_id: str) -> Dict:
    """Build variables matching the GraphQL query signature."""
    return {
        "isBrandPricingPolicyCompliant": True,
        "itemId": str(item_id),
        "loyaltyMembershipInput": {
            "svocID": svoc_id,
            "programTiers": [
                {"tier": "d3c70f2d-10bc-46c0-946a-198a957880f4", "program": "2"},
                {"tier": "5f596644-9457-4f0c-8c54-1db11fb26e83", "program": "7"},
                {"tier": "bc70df95-8342-41f5-b637-99b058478e2e", "program": "647"},
                {"tier": "428699cb-a8c3-432d-954b-dc957b80853a", "program": "1027"},
                {"tier": "153d3233-5135-4531-84ee-8c4d75984d6b", "program": "539"},
                {"tier": "b9369931-793d-4f55-8681-c1ff194886f6", "program": "1905"},
                {"tier": "5e47b3a2-a9d3-4fe8-9edd-5829e7ef4656", "program": "608"},
            ],
        },
        "storeId": str(store_id),
        "zipCode": str(zip_code),
    }

def curl_available() -> bool:
    return shutil.which("curl") is not None

# Prefer curl_cffi for the default (non---impersonate) path.
#
# The gateway fingerprints the TLS handshake, and a shelled-out `curl` presents
# whatever handshake that particular build produces: macOS curl 8.7 on
# SecureTransport/LibreSSL returns 200, while a curl linked against OpenSSL --
# which is what every mainstream Linux ships, and therefore what this runs on in
# production -- returns 403. Relying on it means the scanner works on the
# developer's laptop and falls back to the expensive browser path on the server.
#
# curl_cffi impersonates Chrome's handshake explicitly, so the result no longer
# depends on how the host's curl was compiled. The --impersonate flag already
# used it for a separate, more elaborate code path; this makes the ordinary path
# use the same transport without changing any of the orchestration around it.
#
# HD_HTTP_TRANSPORT=curl restores the subprocess behaviour.
PREFER_CURL_CFFI = os.getenv("HD_HTTP_TRANSPORT", "curl_cffi").strip().lower() in (
    "curl_cffi", "curlcffi", "cffi",
)
CFFI_IMPERSONATE = browser_identity.impersonate_target()

# Fall back to a direct request once every proxy has failed for a store.
# See the note at the fallback itself in scan_store_pair.
DIRECT_FALLBACK_ENABLED = os.getenv("ITEMSEARCH_DIRECT_FALLBACK", "1").strip().lower() not in (
    "0", "false", "no", "off",
)


def _run_curl_cffi(
    url: str,
    headers: Dict[str, str],
    payload_obj: dict,
    proxy: str = None,
) -> Tuple[int, str, str, str, float, int, str, str, str]:
    """curl_cffi equivalent of run_curl, returning the identical 9-tuple."""
    from curl_cffi import requests as cffi_requests

    req_body_raw = json.dumps(payload_obj, separators=(",", ":"))
    cmd_str = f"curl_cffi.post impersonate={CFFI_IMPERSONATE} proxy={proxy or 'DIRECT'} url={url}"
    t0 = time.monotonic()
    try:
        resp = cffi_requests.post(
            url,
            headers=headers,
            data=req_body_raw.encode("utf-8"),
            impersonate=CFFI_IMPERSONATE,
            proxies={"http": proxy, "https": proxy} if proxy else None,
            timeout=20,
        )
    except Exception as exc:
        elapsed = time.monotonic() - t0
        # Exit code 7 mirrors curl's "failed to connect", which the retry logic
        # around this function already understands as a route failure.
        return 0, "", "", cmd_str, elapsed, 7, f"{type(exc).__name__}: {exc}", req_body_raw, ""

    elapsed = time.monotonic() - t0
    resp_body_raw = resp.text or ""
    head = "\r\n".join(f"{k}: {v}" for k, v in (resp.headers or {}).items())
    return (
        int(resp.status_code), head, resp_body_raw, cmd_str, elapsed, 0, "",
        req_body_raw, resp_body_raw,
    )


def run_curl(
    url: str,
    headers: Dict[str, str],
    payload_obj: dict,
    http1: bool = False,
    proxy: str = None,
    do_trace: bool = False
) -> Tuple[int, str, str, str, float, int, str, str, str]:
    """
    Execute a single request.
    Returns (status_code, raw_header_dump, body_pretty, command_string, elapsed_seconds, exit_code, stderr_text, req_body_raw, resp_body_raw)
    """
    # do_trace needs curl's --trace-ascii output, so tracing keeps the
    # subprocess path even when curl_cffi is preferred.
    if PREFER_CURL_CFFI and not do_trace and check_curl_cffi():
        return _run_curl_cffi(url, headers, payload_obj, proxy)

    cmd = ["curl", "-sS", "-D", "-", "-X", "POST", url]
    cmd.insert(1, "--http1.1" if http1 else "--http2")

    # Fail faster on bad proxies / slow connects
    cmd += ["--connect-timeout", "5"]
    cmd += ["--max-time", "20"]
    # Abort very slow / stalled transfers (helps with dead proxies)
    cmd += ["--speed-time", "10", "--speed-limit", "1000"]

    if do_trace:
        cmd += ["-v", "--trace-ascii", "/dev/stderr", "--trace-time"]

    for k, v in headers.items():
        cmd += ["-H", f"{k}: {v}"]

    if proxy:
        cmd += ["--proxy", proxy]

    req_body_raw = json.dumps(payload_obj, separators=(",", ":"))
    t0 = time.monotonic()
    try:
        p = subprocess.run(
            cmd + ["--data-binary", "@-"],
            input=req_body_raw.encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=25,
        )
        elapsed = time.monotonic() - t0
        stdout_text = p.stdout.decode("utf-8", "replace")
        stderr_text = p.stderr.decode("utf-8", "replace")
    except subprocess.TimeoutExpired as e:
        elapsed = time.monotonic() - t0
        stdout_text = ""
        stderr_text = f"TimeoutExpired: {e}"
        head = ""
        resp_body_raw = ""
        body_pretty = ""
        return 0, head, body_pretty, " ".join(cmd), elapsed, 124, stderr_text, req_body_raw, resp_body_raw

    # Split headers/body (handle CONNECT prelude from some proxies)
    if "\r\n\r\n" in stdout_text:
        parts = stdout_text.split("\r\n\r\n")
        if len(parts) >= 2:
            head = "\r\n\r\n".join(parts[:-1])
            resp_body_raw = parts[-1]
        else:
            head, resp_body_raw = "", stdout_text
    elif "\n\n" in stdout_text:
        parts = stdout_text.split("\n\n")
        if len(parts) >= 2:
            head = "\n\n".join(parts[:-1])
            resp_body_raw = parts[-1]
        else:
            head, resp_body_raw = "", stdout_text
    else:
        head, resp_body_raw = "", stdout_text

    # Pretty-print JSON only when tracing/debugging (avoid CPU cost in normal runs)
    body_pretty = resp_body_raw
    if do_trace:
        try:
            parsed = json.loads(resp_body_raw)
            body_pretty = json.dumps(parsed, indent=2, ensure_ascii=False)
        except Exception:
            pass

    # Extract status code (use last HTTP/ status in case of CONNECT block)
    status = 0
    for line in head.splitlines():
        if line.startswith("HTTP/"):
            try:
                status = int(line.split()[1])
            except Exception:
                pass

    return status, head, body_pretty, " ".join(cmd), elapsed, p.returncode, stderr_text, req_body_raw, resp_body_raw

# ---------- MAIN ----------
def main():
    global logger
    ap = argparse.ArgumentParser(description="Fallback-only Home Depot GraphQL fetcher (curl).")
    ap.add_argument("--item", "--itemid", "--itemId", dest="item_id", required=True, help="Home Depot itemId to query")
    ap.add_argument("--http1", action="store_true", help="Use HTTP/1.1 instead of HTTP/2 (optional)")
    ap.add_argument("--debug", action="store_true", help="Print status, headers, and executed curl command")
    ap.add_argument("--out", dest="out_file", default="results.jsonl", help="Output file (newline-delimited JSON)")
    ap.add_argument("--proxies-file", dest="proxies_file", help="Path to proxies list (one proxy per line). If fewer proxies than threads, they will be reused in order.")
    ap.add_argument("--no-proxy", action="store_true", help="Disable proxies and run direct only")
    ap.add_argument("--debug-file", dest="debug_file", default="debug.log", help="Path to write debug logs when --debug is set (file will be cleared at start).")
    # On by default. Nothing in the codebase passed this flag, so every --debug
    # trace carried live Akamai session cookies and, with a credentialed pool,
    # proxy passwords -- straight into a file people paste into bug reports.
    # Masking a cookie value costs nothing to debug against; leaking one does.
    ap.add_argument("--redact-secrets", dest="redact_secrets",
                    action=argparse.BooleanOptionalAction, default=True,
                    help="Mask cookies and tokens in --debug output (default: on; "
                         "pass --no-redact-secrets to see them verbatim)")
    group = ap.add_mutually_exclusive_group(required=True)
    group.add_argument("--storeid", "--storeId", dest="storeid", help="Store ID to look up from stores file and use its zip")
    group.add_argument("--state", dest="state", help="State code to scan (e.g., NY). Scans every store/zip in that state for the item")
    group.add_argument("--scan-all", dest="scan_all", action="store_true", help="Scan all stores in the stores file")
    ap.add_argument("--stores-file", dest="stores_file", default=str(Path(__file__).with_name("stores_by_state.json")), help="Path to stores_by_state.json")
    ap.add_argument("--pairs-file", dest="pairs_file", help="JSON file of store/zip pairs to scan instead of the selected state/store/all set")
    ap.add_argument("--summary-out", dest="summary_out", help="Write a JSON scan summary to this path")
    ap.add_argument("--failed-pairs-out", dest="failed_pairs_out", help="Write unresolved store/zip pairs to this JSON path")
    ap.add_argument("--max-threads", dest="max_threads", type=int, default=200, help="Maximum concurrent store scans (cap).")
    ap.add_argument(
        "--max-proxy-tries",
        dest="max_proxy_tries",
        type=int,
        default=15,
        help="Max distinct proxies to try per store before giving up (only when proxies are enabled).",
    )
    # Internal proxy tuning knobs (kept internal because this script is called by other scripts)
    # (Removed argparse flags: --proxy-top-k, --proxy-cooldown-secs, --proxy-fail-streak)
    PROXY_TOP_K = 10
    PROXY_COOLDOWN_SECS = 90
    PROXY_FAIL_STREAK = 3
    ap.add_argument("--user-id", dest="user_id_cli", help="Logical user id; when provided, also names output file as clearance_items_{user-id}.jsonl")
    ap.add_argument("--cookie", dest="cookie_cli", help="Session cookie string (overrides HD_COOKIE env var)")
    ap.add_argument("--cookie-file", dest="cookie_file", help="Path to file containing session cookie string")
    ap.add_argument("--token", dest="token_cli", help="x-thd-customer-token value (overrides HD_X_THD_CUSTOMER_TOKEN env var)")
    ap.add_argument("--token-file", dest="token_file", help="Path to file containing x-thd-customer-token")
    ap.add_argument("--no-auto-cookie", dest="no_auto_cookie", action="store_true",
                    help="Disable automatic cookie fetching (send no cookie unless HD_COOKIE/--cookie/--cookie-file is provided)")
    ap.add_argument("--refresh-cookies", dest="refresh_cookies", action="store_true",
                    help="Force refresh cookies even if cache is fresh")
    ap.add_argument("--show-browser", dest="show_browser", action="store_true",
                    help="Show browser window when fetching cookies (useful if headless fails)")
    ap.add_argument("--browser", dest="use_browser", action="store_true",
                    help="Use browser-based API requests (bypasses Akamai, uses parallel batches)")
    ap.add_argument("--multi-browser", dest="multi_browser", type=int, default=1,
                    help="Number of parallel browser sessions (use with --browser, each gets own proxy)")
    ap.add_argument(
        "--browser-batch-size",
        dest="browser_batch_size",
        type=int,
        default=int(os.getenv("ITEMSEARCH_BROWSER_BATCH_SIZE", "20")),
        help="Browser mode: requests per JS batch per browser (default: 20)",
    )
    ap.add_argument(
        "--browser-batch-delay",
        dest="browser_batch_delay",
        type=float,
        default=float(os.getenv("ITEMSEARCH_BROWSER_BATCH_DELAY", "0.3")),
        help="Browser mode: delay seconds between batches per browser (default: 0.3)",
    )
    ap.add_argument(
        "--browser-batch-jitter",
        dest="browser_batch_jitter",
        type=float,
        default=float(os.getenv("ITEMSEARCH_BROWSER_BATCH_JITTER", "0.0")),
        help="Browser mode: random 0..jitter seconds added to each batch delay (default: 0.0)",
    )
    ap.add_argument("--impersonate", dest="use_impersonate", action="store_true",
                    help="Use curl_cffi with Chrome TLS impersonation (faster than browser, requires fresh cookies)")
    args = ap.parse_args()
    scan_started_at = time.time()

    # Determine user_id from CLI first (for output naming), then environment.
    user_id_cli = getattr(args, "user_id_cli", None)
    if user_id_cli:
        user_id = user_id_cli
        if args.out_file == "results.jsonl":
            args.out_file = f"clearance_items_{user_id_cli}.jsonl"
    else:
        user_id = os.getenv("HD_USER_ID", DEFAULT_USER_ID)

    # Load cookies: CLI > file > env > explicit refresh/opt-in auto-fetch.
    # Direct Home Depot GraphQL often succeeds with no Cookie header, while stale
    # browser cookies can cause 206 GenericError. Keep the API path no-cookie by
    # default and only fetch browser cookies when explicitly requested.
    cookie_str = None
    if args.cookie_cli:
        cookie_str = args.cookie_cli
    elif args.cookie_file:
        with open(args.cookie_file, "r") as f:
            cookie_str = f.read().strip()
    elif os.getenv("HD_COOKIE"):
        cookie_str = os.getenv("HD_COOKIE")
    elif (
        not args.no_auto_cookie
        and (
            args.refresh_cookies
            or os.getenv("HD_AUTO_COOKIE", "0").strip().lower() in {"1", "true", "yes", "on"}
        )
    ):
        # Try to auto-fetch cookies using browser automation
        try:
            from hd_cookie_fetcher import fetch_fresh_cookies
            logger.info("Auto-fetching fresh cookies...")
            cookie_str = fetch_fresh_cookies(
                headless=not args.show_browser,
                force_refresh=args.refresh_cookies,
            )
            logger.info("Cookies fetched successfully")
        except ImportError:
            logger.warning("hd_cookie_fetcher module not found, using defaults")
            cookie_str = DEFAULT_COOKIE_STRING
        except RuntimeError as e:
            logger.warning("Auto cookie fetch failed: %s", e)
            logger.warning("Install selenium: pip install selenium")
            cookie_str = DEFAULT_COOKIE_STRING
        except Exception as e:
            logger.warning("Auto cookie fetch error: %s", e)
            cookie_str = DEFAULT_COOKIE_STRING
    else:
        cookie_str = DEFAULT_COOKIE_STRING

    # Load token: CLI > file > env > default
    if args.token_cli:
        x_token = args.token_cli
    elif args.token_file:
        with open(args.token_file, "r") as f:
            x_token = f.read().strip()
    else:
        x_token = os.getenv("HD_X_THD_CUSTOMER_TOKEN", DEFAULT_X_THD_CUSTOMER_TOKEN)
    svoc_id = os.getenv("HD_SVOC_ID", DEFAULT_SVOC_ID)
    experience = os.getenv("HD_EXPERIENCE", DEFAULT_EXPERIENCE)
    user_agent = os.getenv("HD_USER_AGENT", DEFAULT_USER_AGENT)

    # ---------------- LOGGING ----------------
    # Always log high-level progress to stderr. When --debug is set, also write
    # verbose request/response details to args.debug_file.
    run_logger = logging.getLogger("hd.itemsearch")
    run_logger.propagate = False
    run_logger.setLevel(logging.DEBUG if args.debug else logging.INFO)

    # Clear and (re)configure handlers each run (important when this file is imported).
    run_logger.handlers.clear()

    console_handler = logging.StreamHandler(stream=sys.stderr)
    console_handler.setLevel(logging.INFO)
    console_formatter = logging.Formatter("[%(levelname)s] %(message)s")
    console_handler.setFormatter(console_formatter)
    run_logger.addHandler(console_handler)

    file_handler = None
    if args.debug:
        file_handler = logging.FileHandler(args.debug_file, mode="w", encoding="utf-8")
        file_handler.setLevel(logging.DEBUG)
        file_formatter = logging.Formatter("%(message)s")
        file_handler.setFormatter(file_formatter)
        run_logger.addHandler(file_handler)

    def dbg(msg: str):
        # Keep existing dbg() call sites working.
        if args.debug:
            run_logger.debug(msg.rstrip())

    if args.debug:
        dbg("==== RUN START =================================================")
        dbg(f"utc_start={datetime.datetime.now(datetime.UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')}")
        dbg(f"item_id={args.item_id} experience={experience} user_id={user_id}")

    if not curl_available():
        logger.error("curl not found on PATH. Install curl to proceed.")
        sys.exit(2)

    # Load proxies
    proxies = []
    proxies_path = None
    if args.no_proxy:
        proxies_path = None
    elif args.proxies_file:
        proxies_path = args.proxies_file
    else:
        default_proxies_path = Path(__file__).with_name("proxies.txt")
        if default_proxies_path.exists():
            proxies_path = str(default_proxies_path)

    if proxies_path is not None:
        try:
            proxies = load_proxies(proxies_path)
        except Exception as e:
            logger.error("Failed to read proxies file '%s': %s", proxies_path, e)
            sys.exit(2)

    proxies_n = len(proxies)
    if args.debug:
        dbg(f"[debug] loaded {proxies_n} proxies from {proxies_path or 'none'}")
    logger.info(f"Proxies loaded: {proxies_n} ({proxies_path or 'none'})")

    # Proxy health/scoring:
    # - HTTP 407 => likely wrong credentials / IP authorization: blacklist quickly.
    # - Other repeated failures (timeouts, 206 GenericError, non-JSON, etc.) => cooldown temporarily.
    bad_proxies = set()
    proxy_407_counts = {}
    proxy_success = {}
    proxy_fail = {}
    proxy_fail_streak = {}
    proxy_cooldown_until = {}
    proxy_health_lock = threading.Lock()
    shared_proxy_state = _load_proxy_state_file(ITEMSEARCH_PROXY_STATE_PATH)

    for proxy, meta in shared_proxy_state.items():
        normalized_proxy = _normalize_proxy_key(proxy)
        if not normalized_proxy:
            continue
        if bool(meta.get("bad")):
            bad_proxies.add(normalized_proxy)
        proxy_407_counts[normalized_proxy] = max(0, int(meta.get("proxy_407_count") or 0))
        proxy_success[normalized_proxy] = max(0, int(meta.get("success_count") or 0))
        proxy_fail[normalized_proxy] = max(0, int(meta.get("failure_count") or 0))
        proxy_fail_streak[normalized_proxy] = max(0, int(meta.get("failure_streak") or 0))
        proxy_cooldown_until[normalized_proxy] = float(meta.get("cooldown_until") or 0)

    def persist_proxy_state() -> None:
        now = time.time()
        with proxy_health_lock:
            state: dict[str, dict] = {}
            tracked_proxies = set(proxy_success) | set(proxy_fail) | set(proxy_fail_streak) | set(proxy_cooldown_until) | set(proxy_407_counts) | set(bad_proxies)
            for proxy in tracked_proxies:
                normalized_proxy = _normalize_proxy_key(proxy)
                if not normalized_proxy:
                    continue
                cooldown_until = float(proxy_cooldown_until.get(normalized_proxy, 0) or 0)
                updated_at = float((shared_proxy_state.get(normalized_proxy) or {}).get("updated_at") or now)
                if cooldown_until <= now and (now - updated_at) > ITEMSEARCH_PROXY_STATE_RETENTION_SECS:
                    continue
                state[normalized_proxy] = {
                    "bad": normalized_proxy in bad_proxies,
                    "proxy_407_count": max(0, int(proxy_407_counts.get(normalized_proxy, 0) or 0)),
                    "success_count": max(0, int(proxy_success.get(normalized_proxy, 0) or 0)),
                    "failure_count": max(0, int(proxy_fail.get(normalized_proxy, 0) or 0)),
                    "failure_streak": max(0, int(proxy_fail_streak.get(normalized_proxy, 0) or 0)),
                    "cooldown_until": cooldown_until,
                    "updated_at": now,
                }
            shared_proxy_state.clear()
            shared_proxy_state.update(state)
        _save_proxy_state_file(ITEMSEARCH_PROXY_STATE_PATH, state)

    def note_proxy_407(proxy: str):
        if not proxy:
            return
        proxy = _normalize_proxy_key(proxy)
        with proxy_health_lock:
            proxy_407_counts[proxy] = proxy_407_counts.get(proxy, 0) + 1
            # Mark proxy bad after 2 auth failures; this avoids overreacting to a single transient 407.
            if proxy_407_counts[proxy] >= 2:
                bad_proxies.add(proxy)
        persist_proxy_state()

    def is_proxy_bad(proxy: str) -> bool:
        if not proxy:
            return False
        with proxy_health_lock:
            return proxy in bad_proxies

    def note_proxy_success(proxy: str):
        if not proxy:
            return
        proxy = _normalize_proxy_key(proxy)
        now = time.time()
        with proxy_health_lock:
            proxy_success[proxy] = proxy_success.get(proxy, 0) + 1
            proxy_fail_streak[proxy] = 0
            # Clear cooldown on success
            if proxy_cooldown_until.get(proxy, 0) > now:
                proxy_cooldown_until[proxy] = 0
        persist_proxy_state()

    def note_proxy_failure(proxy: str):
        if not proxy:
            return
        proxy = _normalize_proxy_key(proxy)
        now = time.time()
        with proxy_health_lock:
            proxy_fail[proxy] = proxy_fail.get(proxy, 0) + 1
            proxy_fail_streak[proxy] = proxy_fail_streak.get(proxy, 0) + 1
            if proxy_fail_streak[proxy] >= PROXY_FAIL_STREAK:
                # Put proxy on cooldown (temporary sideline)
                proxy_cooldown_until[proxy] = now + float(PROXY_COOLDOWN_SECS)
                proxy_fail_streak[proxy] = 0
        persist_proxy_state()

    def is_proxy_on_cooldown(proxy: str) -> bool:
        if not proxy:
            return False
        now = time.time()
        with proxy_health_lock:
            return proxy_cooldown_until.get(proxy, 0) > now

    def proxy_score(proxy: str) -> int:
        """Higher is better. Favor proven-good proxies; penalize frequent failures."""
        with proxy_health_lock:
            s = proxy_success.get(proxy, 0)
            f = proxy_fail.get(proxy, 0)
        # Weight success more heavily than failure.
        return (3 * s) - (2 * f)

    def pick_proxy(excluded: set) -> str | None:
        """Pick a proxy not in excluded/bad/cooldown. Randomly choose among top-K by score."""
        candidates = []
        for p in proxies:
            if p in excluded:
                continue
            if is_proxy_bad(p) or is_proxy_on_cooldown(p):
                continue
            # Use a heap of (-score, rand, proxy) so smallest is best
            candidates.append((-proxy_score(p), random.random(), p))

        if not candidates:
            return None

        # Keep only the best K by score
        k = max(1, min(PROXY_TOP_K, len(candidates)))
        topk = heapq.nsmallest(k, candidates)
        return random.choice(topk)[2]

    if not cookie_str:
        logger.info("No Home Depot cookie configured; using no-cookie API requests.")

    base_headers = build_headers(
        experience_name=experience,
        user_agent=user_agent,
        cookie_str=cookie_str,
        x_thd_customer_token=x_token,
    )
    # Cookie and token headers are optional in direct API mode; stale cookies can
    # trigger 206 GenericError, so the default path intentionally omits Cookie.

    if args.debug:
        dbg("[debug] static-headers (possibly redacted):")
        dbg(_fmt_json_for_log(_redact_headers_for_log(base_headers, args.redact_secrets)))
        dbg("[debug] full request/response logging enabled (raw + pretty); curl -v --trace-ascii is active")

    def do_fetch(store_id: str, zip_code: str, proxy: str = None, attempt: int = None):
        payload = {
            "operationName": "productClientOnlyProduct",
            "variables": build_variables(args.item_id, store_id, zip_code, svoc_id),
            "query": GRAPHQL_QUERY,
        }
        hdrs = dict(base_headers)
        hdrs.update(new_trace_headers())
        status, head, body_pretty, cmd_str, elapsed, rc, stderr_text, req_raw, resp_raw = run_curl(
            URL, hdrs, payload, http1=args.http1, proxy=proxy, do_trace=args.debug
        )
        if args.debug:
            _log_http_exchange(
                dbg,
                phase="productClientOnlyProduct",
                url=URL,
                store_id=store_id,
                zip_code=zip_code,
                attempt=attempt,
                proxy=proxy,
                headers=hdrs,
                payload_obj=payload,
                curl_cmd=cmd_str,
                status=status,
                elapsed_ms=elapsed * 1000.0,
                resp_head=head,
                resp_body=body_pretty,
                req_body_raw=req_raw,
                resp_body_raw=resp_raw,
                redact=args.redact_secrets,
            )
            if stderr_text:
                if args.redact_secrets:
                    dbg("[productClientOnlyProduct] curl-trace: <redacted; raw curl trace can include split Set-Cookie values>")
                else:
                    dbg(f"[productClientOnlyProduct] curl-trace:\n{stderr_text.strip()}")
            if rc != 0:
                dbg(f"[productClientOnlyProduct] curl-exit={rc}")

        # Return raw body for parsing (pretty body is only for logs)
        return status, resp_raw

    def do_aislebay_fetch(store_id: str, store_sku_ids: list, proxy: str = None, attempt: int = None):
        payload = {
            "operationName": "AisleBayInformationModel",
            "variables": {
                "isPrimary": "true",
                "storeId": str(store_id),
                "storeSkuIds": [str(x) for x in store_sku_ids],
            },
            "query": AISLEBAY_QUERY,
        }
        hb = dict(base_headers)
        hb.update(new_trace_headers())

        status, head, body_pretty, cmd_str, elapsed, rc, stderr_text, req_raw, resp_raw = run_curl(
            AISLEBAY_URL, hb, payload, http1=args.http1, proxy=proxy, do_trace=args.debug
        )
        if args.debug:
            _log_http_exchange(
                dbg,
                phase="aislebay",
                url=AISLEBAY_URL,
                store_id=store_id,
                zip_code=None,
                attempt=attempt,
                proxy=proxy,
                headers=hb,
                payload_obj=payload,
                curl_cmd=cmd_str,
                status=status,
                elapsed_ms=elapsed * 1000.0,
                resp_head=head,
                resp_body=body_pretty,
                req_body_raw=req_raw,
                resp_body_raw=resp_raw,
                redact=args.redact_secrets,
            )
            if stderr_text:
                if args.redact_secrets:
                    dbg("[aislebay] curl-trace: <redacted; raw curl trace can include split Set-Cookie values>")
                else:
                    dbg(f"[aislebay] curl-trace:\n{stderr_text.strip()}")
            if rc != 0:
                dbg(f"[aislebay] curl-exit={rc}")

        return status, resp_raw

    def do_aislebay_fetch_checked(store_id: str, store_sku_ids: list, proxy: str = None, attempt: int = None):
        """
        Fetch aisle/bay, retrying while the endpoint returns degraded responses.

        Returns ``(status, body, outcome)`` where outcome is the final
        classification. Callers should only treat ``"data"`` and ``"empty"`` as
        answers; ``"degraded"``/``"invalid"`` means we never got one and the
        location fields should be left unknown rather than recorded as N/A.
        """
        status, body, outcome = 0, "", "invalid"
        for i in range(AISLEBAY_MAX_ATTEMPTS):
            status, body = do_aislebay_fetch(store_id, store_sku_ids, proxy=proxy, attempt=attempt)
            outcome = classify_aislebay_response(body)
            if outcome in ("data", "empty"):
                return status, body, outcome
            if i < AISLEBAY_MAX_ATTEMPTS - 1 and AISLEBAY_RETRY_BASE_SECONDS:
                time.sleep(AISLEBAY_RETRY_BASE_SECONDS * (2 ** i))
        logger.warning(
            "aislebay: no usable response for store=%s skus=%s after %d attempts (last=%s, http=%s)",
            store_id, store_sku_ids, AISLEBAY_MAX_ATTEMPTS, outcome, status,
        )
        return status, body, outcome

    def do_media_price_inventory_fetch(store_id: str, item_ids: list, proxy: str = None, attempt: int = None):
        payload = {
            "operationName": "mediaPriceInventory",
            "variables": {
                "excludeInventory": False,
                "isBrandPricingPolicyCompliant": True,
                "itemIds": [str(x) for x in item_ids],
                "storeId": str(store_id),
            },
            "query": MEDIA_PRICE_INVENTORY_QUERY,
        }
        hb = dict(base_headers)
        hb.update(new_trace_headers())

        status, head, body_pretty, cmd_str, elapsed, rc, stderr_text, req_raw, resp_raw = run_curl(
            MEDIA_PRICE_INVENTORY_URL, hb, payload, http1=args.http1, proxy=proxy, do_trace=args.debug
        )
        if args.debug:
            _log_http_exchange(
                dbg,
                phase="mediaPriceInventory",
                url=MEDIA_PRICE_INVENTORY_URL,
                store_id=store_id,
                zip_code=None,
                attempt=attempt,
                proxy=proxy,
                headers=hb,
                payload_obj=payload,
                curl_cmd=cmd_str,
                status=status,
                elapsed_ms=elapsed * 1000.0,
                resp_head=head,
                resp_body=body_pretty,
                req_body_raw=req_raw,
                resp_body_raw=resp_raw,
                redact=args.redact_secrets,
            )
            if stderr_text:
                if args.redact_secrets:
                    dbg("[mediaPriceInventory] curl-trace: <redacted; raw curl trace can include split Set-Cookie values>")
                else:
                    dbg(f"[mediaPriceInventory] curl-trace:\n{stderr_text.strip()}")
            if rc != 0:
                dbg(f"[mediaPriceInventory] curl-exit={rc}")

        return status, resp_raw

    use_media_price_inventory_stock = not bool(args.scan_all)

    def maybe_override_instore_stock(rec: dict, store_id: str, proxy: str, attempt: int):
        if not use_media_price_inventory_stock:
            return
        try:
            status, mpi_body_raw = do_media_price_inventory_fetch(
                store_id, [args.item_id], proxy=proxy, attempt=attempt
            )
            if status != 200:
                return
            qty = parse_media_price_inventory_stock(mpi_body_raw, args.item_id)
            if qty is None:
                return
            rec["inStoreStock"] = qty
        except Exception as e:
            if args.debug:
                dbg(f"[debug] mediaPriceInventory stock failed store {store_id}: {e}")

    def refresh_direct_request_headers(*, reason: str) -> bool:
        """Refresh cookie-backed curl headers for last-chance direct fallback scans."""
        nonlocal cookie_str, base_headers
        if args.no_auto_cookie:
            logger.info("[browser] Skipping direct curl cookie refresh (%s): --no-auto-cookie enabled", reason)
            return False
        try:
            from hd_cookie_fetcher import fetch_fresh_cookies
        except ImportError:
            logger.warning("[browser] Cannot refresh direct curl cookies (%s): hd_cookie_fetcher unavailable", reason)
            return False

        try:
            logger.info("[browser] Refreshing direct curl cookies before fallback (%s)...", reason)
            cookie_str = fetch_fresh_cookies(
                headless=not args.show_browser,
                force_refresh=True,
            )
            base_headers = build_headers(
                experience_name=experience,
                user_agent=user_agent,
                cookie_str=cookie_str,
                x_thd_customer_token=x_token,
            )
            logger.info("[browser] Refreshed direct curl cookies successfully")
            return True
        except Exception as exc:
            logger.warning("[browser] Direct curl cookie refresh failed (%s): %s", reason, exc)
            return False

    # Determine mode
    stores_path = args.stores_file
    if not os.path.exists(stores_path):
        logger.error("stores file not found: %s", stores_path)
        logger.error("Provide it with --stores-file /path/to/stores_by_state.json")
        sys.exit(2)

    stores_map = load_stores_map(stores_path)

    # Build list of (storeId, zip) pairs to query
    if args.scan_all:
        pairs = list(iter_all_pairs(stores_map))
    elif args.state:
        try:
            pairs = list(iter_state_pairs(stores_map, args.state))
        except ValueError as e:
            logger.error("%s", e)
            sys.exit(2)
    else:
        try:
            pairs = [resolve_storeid_to_zip(stores_map, args.storeid)]
        except ValueError as e:
            logger.error("%s", e)
            sys.exit(2)

    if args.pairs_file:
        try:
            pairs = load_store_zip_pairs_file(args.pairs_file)
        except ValueError as e:
            logger.error("%s", e)
            sys.exit(2)
        logger.info("Loaded %d targeted store/zip pair(s) from %s", len(pairs), args.pairs_file)

    # Browser-based scanning mode (bypasses Akamai with parallel batches)
    # Now supports multi-browser with proxies and combined product+MPI requests
    if args.use_browser:
        num_browsers = args.multi_browser
        if num_browsers > 1:
            logger.info("Scanning %d store(s) using %d parallel browser sessions...", len(pairs), num_browsers)
        else:
            logger.info("Scanning %d store(s) using browser-based API...", len(pairs))

        batch_size = max(1, int(args.browser_batch_size or 1))
        batch_delay = max(0.0, float(args.browser_batch_delay or 0.0))
        batch_jitter = max(0.0, float(args.browser_batch_jitter or 0.0))
        logger.info(
            "Browser mode enabled: stores=%s browsers=%s batch_size=%s delay=%.2fs jitter=%.2fs proxies=%s",
            len(pairs),
            num_browsers,
            batch_size,
            batch_delay,
            batch_jitter,
            proxies_n,
        )

        if args.debug:
            dbg(f"[browser] scanning {len(pairs)} store(s) with {num_browsers} browser(s)")

        try:
            from hd_browser_api import fetch_products_batch, fetch_products_multi_browser
        except ImportError as e:
            logger.error("Cannot import hd_browser_api: %s", e)
            logger.error("Make sure hd_browser_api.py is in the same directory")
            sys.exit(2)

        # Debug callback for browser API
        def browser_debug(msg):
            if args.debug:
                dbg(msg)

        def _pick_retry_proxy(*, exclude: set[str] | None = None) -> str | None:
            if proxies_n <= 0:
                return None
            excluded = {_normalize_proxy_key(proxy) for proxy in (exclude or set()) if proxy}
            return pick_proxy(excluded)

        # Choose single or multi-browser mode
        # Use multi-browser for parallel sessions, single-browser otherwise
        single_proxy = None
        if num_browsers > 1 and proxies_n > 0:
            eligible_proxies = [
                proxy for proxy in proxies
                if not is_proxy_bad(proxy) and not is_proxy_on_cooldown(proxy)
            ]
            if not eligible_proxies:
                eligible_proxies = list(proxies)
            results_gen = fetch_products_multi_browser(
                item_id=args.item_id,
                store_zip_pairs=pairs,
                proxies=eligible_proxies,
                num_browsers=num_browsers,
                headless=False,
                minimized=True,  # Hidden but not headless
                batch_size=batch_size,
                delay_between_batches=batch_delay,
                delay_jitter=batch_jitter,
                debug_callback=browser_debug if args.debug else None,
            )
        else:
            # Single browser mode - pick a random proxy if available
            if proxies_n > 0:
                single_proxy = _pick_retry_proxy()
                if args.debug:
                    dbg(f"[browser] Using proxy: {single_proxy.split('@')[-1] if '@' in single_proxy else single_proxy}")

            results_gen = fetch_products_batch(
                item_id=args.item_id,
                store_zip_pairs=pairs,
                headless=False,
                minimized=True,  # Hidden but not headless
                batch_size=batch_size,
                delay_between_batches=batch_delay,
                debug_callback=browser_debug if args.debug else None,
                proxy=single_proxy,
            )

        def _log_browser_store_exchange(*, store_id: str, zip_code: str, success: bool, error: str | None, product: dict | None, mpi: dict | None):
            """Log what was 'requested' and what was returned in --browser mode.

            We can't see the internal browser request headers here, but we can log the
            effective GraphQL operation variables per store plus the returned payloads.
            """
            # Synthesize the same logical request payloads that the browser layer sends.
            product_req = {
                "operationName": "productClientOnlyProduct",
                "variables": build_variables(args.item_id, store_id, zip_code, svoc_id),
            }
            mpi_req = {
                "operationName": "mediaPriceInventory",
                "variables": {
                    "excludeInventory": False,
                    "isBrandPricingPolicyCompliant": True,
                    "itemIds": [str(args.item_id)],
                    "storeId": str(store_id),
                },
            }

            # Always show a compact summary to stderr.
            if success:
                stock = None
                if isinstance(mpi, dict):
                    stock = mpi.get("stock")
                logger.info(f"[browser] store={store_id} zip={zip_code} OK stock={stock}")
            else:
                logger.info(f"[browser] store={store_id} zip={zip_code} FAILED error={error}")

            # Verbose debug file: include request + response payloads.
            if not args.debug:
                return

            ts = datetime.datetime.now(datetime.UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            dbg(f"[{ts}] [browser.store] store={store_id} zip={zip_code} success={success}")
            if error:
                dbg(f"[browser.store] error={error}")
            dbg(f"[browser.store] request.productClientOnlyProduct={_fmt_json_for_log(product_req)}")
            dbg(f"[browser.store] request.mediaPriceInventory={_fmt_json_for_log(mpi_req)}")
            if product is not None:
                dbg(f"[browser.store] response.product={_fmt_json_for_log_trunc(product, max_chars=12000)}")
            if mpi is not None:
                dbg(f"[browser.store] response.mpi={_fmt_json_for_log_trunc(mpi, max_chars=12000)}")

        count = 0
        retry_pairs: list[tuple[str, str]] = []
        retry_seen: set[tuple[str, str]] = set()
        written_pairs: set[tuple[str, str]] = set()
        last_browser_errors: dict[tuple[str, str], str] = {}
        single_store_fast_fallback_enabled = (
            os.getenv("HD_BROWSER_SINGLE_STORE_FAST_FALLBACK", "1").strip().lower()
            in ("1", "true", "yes")
        )

        def _handle_browser_result(result: dict, *, pass_name: str):
            nonlocal count
            sid = str(result.get("store_id"))
            zc = str(result.get("zip_code"))
            key = (sid, zc)
            error_message = str(result.get("error") or "")
            result_proxy = _normalize_proxy_key(result.get("proxy"))

            # Log request/response details for every store result (success or failure)
            _log_browser_store_exchange(
                store_id=sid,
                zip_code=zc,
                success=bool(result.get("success")),
                error=error_message,
                product=result.get("product"),
                mpi=result.get("mpi"),
            )

            if not result.get("success"):
                last_browser_errors[key] = error_message
                if result_proxy and _is_transient_browser_scan_error(error_message):
                    note_proxy_failure(result_proxy)
                if key not in retry_seen:
                    retry_pairs.append(key)
                    retry_seen.add(key)
                if args.debug:
                    dbg(f"[browser:{pass_name}] store {sid} FAILED: {error_message}")
                return

            product = result.get("product")
            mpi = result.get("mpi", {})
            last_browser_errors.pop(key, None)
            if result_proxy:
                note_proxy_success(result_proxy)

            if not product:
                if key not in retry_seen:
                    retry_pairs.append(key)
                    retry_seen.add(key)
                return

            # Start AisleBay fetch in parallel (best-effort)
            store_sku = ((product or {}).get("identifiers") or {}).get("storeSkuNumber") if isinstance(product, dict) else None
            sku_ids = [store_sku] if store_sku else [args.item_id]
            ab_fut = None
            ab_exec = None
            try:
                ab_exec = concurrent.futures.ThreadPoolExecutor(max_workers=1)
                ab_fut = ab_exec.submit(do_aislebay_fetch, sid, sku_ids, None, None)
            except Exception:
                ab_fut = None

            rec = _parse_browser_product(product, sid, zc, args.item_id)
            if rec is None:
                if key not in retry_seen:
                    retry_pairs.append(key)
                    retry_seen.add(key)
                return

            # Merge MPI fields
            if isinstance(mpi, dict) and mpi:
                if mpi.get("stock") is not None:
                    rec["inStoreStock"] = mpi["stock"]
                if mpi.get("value") is not None:
                    rec["value"] = str(mpi["value"])
                if mpi.get("original") is not None:
                    rec["original"] = str(mpi["original"])
                if mpi.get("dollarOff") is not None:
                    rec["dollarOff"] = str(mpi["dollarOff"])
                if mpi.get("percentageOff") is not None:
                    rec["percentageOff"] = str(mpi["percentageOff"])

            # Merge AisleBay fields
            if ab_fut is not None:
                try:
                    _, ab_body_raw = ab_fut.result(timeout=20)
                    ab_fields = parse_aislebay_to_fields(ab_body_raw)
                    if isinstance(rec.get("AisleBay"), dict):
                        rec["AisleBay"].update(ab_fields)
                    else:
                        rec["AisleBay"] = dict(ab_fields)
                except Exception:
                    pass
                finally:
                    try:
                        if ab_exec is not None:
                            ab_exec.shutdown(wait=False, cancel_futures=False)
                    except Exception:
                        pass

            # Avoid duplicate writes across passes
            if key in written_pairs:
                return

            out_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            out_f.flush()
            written_pairs.add(key)
            count += 1

            if args.debug:
                dbg(f"[browser:{pass_name}] store {sid} OK, stock={rec.get('inStoreStock')}")

        with open(args.out_file, "w", encoding="utf-8") as out_f:
            def _write_direct_curl_record(store_id: str, zip_code: str, *, attempt_label: str) -> bool:
                nonlocal count
                key = (str(store_id), str(zip_code))
                if key in written_pairs:
                    return True

                attempts = 0
                while attempts < 3:
                    attempts += 1
                    status, body_raw = do_fetch(store_id, zip_code, proxy=None, attempt=attempts)
                    if status != 200 or not is_graphql_ok(body_raw):
                        continue

                    rec = parse_product_to_record(body_raw, store_id, zip_code, args.item_id)
                    if rec is None:
                        continue

                    maybe_override_instore_stock(rec, store_id, proxy=None, attempt=attempts)
                    store_sku = extract_store_sku(body_raw)
                    sku_ids = [store_sku] if store_sku else [args.item_id]

                    try:
                        _, ab_body_raw, ab_outcome = do_aislebay_fetch_checked(
                            store_id, sku_ids, proxy=None, attempt=attempts
                        )
                        apply_aislebay_to_record(rec, ab_body_raw, ab_outcome)
                    except Exception:
                        pass

                    out_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    out_f.flush()
                    written_pairs.add(key)
                    count += 1
                    logger.info(
                        "[browser] direct curl fallback recovered store=%s zip=%s on %s attempt %s",
                        store_id,
                        zip_code,
                        attempt_label,
                        attempts,
                    )
                    return True

                logger.info(
                    "[browser] direct curl fallback still failed for store=%s zip=%s after %s attempts (%s)",
                    store_id,
                    zip_code,
                    attempts,
                    attempt_label,
                )
                return False

            # Pass 1
            for result in results_gen:
                _handle_browser_result(result, pass_name="pass1")

            skip_remaining_browser_retries = False
            if (
                single_store_fast_fallback_enabled
                and len(pairs) == 1
                and len(retry_pairs) == 1
            ):
                failed_pair = retry_pairs[0]
                failure_message = last_browser_errors.get(failed_pair, "")
                if _is_transient_browser_scan_error(failure_message):
                    skip_remaining_browser_retries = True
                    logger.info(
                        "[browser] Single-store scan hit a transient browser/proxy failure; "
                        "skipping extra browser retries and moving straight to refreshed curl fallback "
                        "for store=%s zip=%s (%s)",
                        failed_pair[0],
                        failed_pair[1],
                        failure_message,
                    )

            # Pass 2 (retry failures once)
            if retry_pairs and not skip_remaining_browser_retries:
                logger.info(f"[browser] Retrying {len(retry_pairs)} failed store(s) once...")

                # Re-run the same generator over only the failed pairs
                if num_browsers > 1 and proxies_n > 0:
                    results_gen_retry = fetch_products_multi_browser(
                        item_id=args.item_id,
                        store_zip_pairs=retry_pairs,
                        proxies=proxies,
                        num_browsers=num_browsers,
                        headless=False,
                        minimized=True,
                        batch_size=batch_size,
                        delay_between_batches=batch_delay,
                        delay_jitter=batch_jitter,
                        debug_callback=browser_debug if args.debug else None,
                    )
                else:
                    # Pick a different random proxy for retry
                    retry_proxy = None
                    if proxies_n > 0:
                        retry_proxy = _pick_retry_proxy(exclude={single_proxy} if single_proxy else None)

                    results_gen_retry = fetch_products_batch(
                        item_id=args.item_id,
                        store_zip_pairs=retry_pairs,
                        headless=False,
                        minimized=True,
                        batch_size=batch_size,
                        delay_between_batches=batch_delay,
                        debug_callback=browser_debug if args.debug else None,
                        proxy=retry_proxy,
                    )

                for result in results_gen_retry:
                    _handle_browser_result(result, pass_name="retry")

            remaining_retry_pairs = [pair for pair in retry_pairs if pair not in written_pairs]
            if (
                remaining_retry_pairs
                and single_proxy is not None
                and not skip_remaining_browser_retries
            ):
                logger.info("[browser] Retrying %d failed store(s) direct (no proxy)...", len(remaining_retry_pairs))
                results_gen_direct = fetch_products_batch(
                    item_id=args.item_id,
                    store_zip_pairs=remaining_retry_pairs,
                    headless=False,
                    minimized=True,
                    batch_size=batch_size,
                    delay_between_batches=batch_delay,
                    debug_callback=browser_debug if args.debug else None,
                    proxy=None,
                )

                for result in results_gen_direct:
                    _handle_browser_result(result, pass_name="direct")

            remaining_retry_pairs = [pair for pair in retry_pairs if pair not in written_pairs]
            if remaining_retry_pairs:
                logger.info(
                    "[browser] Falling back to direct curl scan for %d unresolved store(s)...",
                    len(remaining_retry_pairs),
                )
                refreshed = refresh_direct_request_headers(reason="browser fallback exhausted")
                curl_attempt_label = "refreshed-cookie curl fallback" if refreshed else "curl fallback"
                for sid, zc in remaining_retry_pairs:
                    _write_direct_curl_record(sid, zc, attempt_label=curl_attempt_label)
                remaining_retry_pairs = [pair for pair in retry_pairs if pair not in written_pairs]

        out_path = Path(args.out_file).resolve()
        write_scan_artifacts(
            args=args,
            mode="browser",
            started_at=scan_started_at,
            pairs=pairs,
            written_count=count,
            failed_pairs=remaining_retry_pairs,
        )
        if args.debug:
            dbg("==== RUN END ===================================================")
            dbg(f"utc_end={datetime.datetime.now(datetime.UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')} wrote_results={count}")

        logger.info("Wrote %d result(s) to %s", count, out_path)
        sys.exit(0)

    # curl_cffi impersonate mode - uses Chrome TLS fingerprint with fresh cookies
    if args.use_impersonate:
        if not check_curl_cffi():
            logger.error("curl_cffi not available. Install with: pip install curl_cffi")
            sys.exit(2)

        logger.info("Scanning %d store(s) using curl_cffi with Chrome TLS fingerprint...", len(pairs))
        logger.info(f"Impersonate mode enabled: stores={len(pairs)} proxies={proxies_n}")
        if args.debug:
            dbg(f"[impersonate] scanning {len(pairs)} store(s) with curl_cffi")

        # Need fresh cookies from browser for this to work
        if not cookie_str:
            logger.error("Impersonate mode requires fresh cookies. Set HD_COOKIE or run without --no-auto-cookie.")
            sys.exit(2)

        def do_impersonate_fetch(store_id: str, zip_code: str, proxy: str = None) -> Tuple[int, str]:
            """Make request using curl_cffi with Chrome impersonation."""
            payload = {
                "operationName": "productClientOnlyProduct",
                "variables": build_variables(args.item_id, store_id, zip_code, svoc_id),
                "query": GRAPHQL_QUERY,
            }
            hdrs = dict(base_headers)
            hdrs.update(new_trace_headers())

            status, body, elapsed = run_curl_cffi(URL, hdrs, payload, proxy=proxy)

            if args.debug:
                # Pretty-print JSON when possible; otherwise keep raw text.
                try:
                    body_pretty = json.dumps(json.loads(body), indent=2, ensure_ascii=False)
                except Exception:
                    body_pretty = body

                req_raw = json.dumps(payload, separators=(",", ":"))
                _log_http_exchange(
                    dbg,
                    phase="impersonate.productClientOnlyProduct",
                    url=URL,
                    store_id=store_id,
                    zip_code=zip_code,
                    attempt=None,
                    proxy=proxy,
                    headers=hdrs,
                    payload_obj=payload,
                    curl_cmd=f"curl_cffi.post impersonate=chrome proxy={proxy or 'DIRECT'}",
                    status=status,
                    elapsed_ms=elapsed * 1000.0,
                    resp_head=None,
                    resp_body=body_pretty if isinstance(body_pretty, str) else str(body_pretty),
                    req_body_raw=req_raw,
                    resp_body_raw=body,
                    redact=args.redact_secrets,
                )

            return status, body

        # Parallel scanning with ThreadPoolExecutor
        imp_max_workers = min(len(pairs), args.max_threads)
        if proxies_n:
            imp_max_workers = min(imp_max_workers, proxies_n * 2)

        logger.info("Impersonate mode using %d parallel workers", imp_max_workers)

        def scan_store_impersonate(idx: int, sid: str, zc: str):
            """Scan a single store using curl_cffi."""
            # Try with proxies if available
            if proxies_n:
                proxy = proxies[idx % proxies_n]
                for attempt in range(3):
                    try:
                        status, body = do_impersonate_fetch(sid, zc, proxy=proxy)
                        if status == 200 and is_graphql_ok(body):
                            rec = parse_product_to_record(body, sid, zc, args.item_id)
                            if rec:
                                return rec
                    except Exception as e:
                        if args.debug:
                            dbg(f"[impersonate] store {sid} attempt {attempt+1} error: {e}")
                    # Try different proxy on retry
                    proxy = proxies[(idx + attempt + 1) % proxies_n]
            else:
                # No proxies - direct connection
                for attempt in range(3):
                    try:
                        status, body = do_impersonate_fetch(sid, zc, proxy=None)
                        if status == 200 and is_graphql_ok(body):
                            rec = parse_product_to_record(body, sid, zc, args.item_id)
                            if rec:
                                return rec
                    except Exception as e:
                        if args.debug:
                            dbg(f"[impersonate] store {sid} attempt {attempt+1} error: {e}")
            return None

        count = 0
        failed_pairs: list[tuple[int, str, str]] = []  # (idx, sid, zc)

        def run_impersonate_batch(batch_pairs: list[tuple[int, str, str]], *, pass_name: str):
            nonlocal count
            local_fail: list[tuple[int, str, str]] = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=imp_max_workers) as ex:
                futures = {
                    ex.submit(scan_store_impersonate, idx, sid, zc): (idx, sid, zc)
                    for (idx, sid, zc) in batch_pairs
                }
                for fut in concurrent.futures.as_completed(futures):
                    idx, sid, zc = futures[fut]
                    try:
                        rec = fut.result()
                    except Exception as e:
                        if args.debug:
                            dbg(f"[impersonate:{pass_name}] worker error store {sid}: {e}")
                        local_fail.append((idx, sid, zc))
                        continue
                    if rec is None:
                        local_fail.append((idx, sid, zc))
                        continue
                    out_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    count += 1
            return local_fail

        with open(args.out_file, "w", encoding="utf-8") as out_f:
            # Pass 1
            initial_pairs = [(idx, sid, zc) for idx, (sid, zc) in enumerate(pairs)]
            failed_pairs = run_impersonate_batch(initial_pairs, pass_name="pass1")

            # Pass 2 (retry once)
            if failed_pairs:
                logger.info(f"[impersonate] Retrying {len(failed_pairs)} failed store(s) once...")
                failed_pairs = run_impersonate_batch(failed_pairs, pass_name="retry")

        out_path = Path(args.out_file).resolve()
        write_scan_artifacts(
            args=args,
            mode="impersonate",
            started_at=scan_started_at,
            pairs=pairs,
            written_count=count,
            failed_pairs=failed_pairs,
        )
        if args.debug:
            dbg("==== RUN END ===================================================")
            dbg(f"utc_end={datetime.datetime.now(datetime.UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')} wrote_results={count}")

        logger.info("Wrote %d result(s) to %s", count, out_path)
        sys.exit(0)

    # Threaded curl-based scanning
    max_workers = min(len(pairs), args.max_threads)
    if proxies_n:
        max_workers = min(max_workers, proxies_n * 2)

    if args.debug:
        logger.debug("scanning %d store(s) with up to %d thread(s)", len(pairs), max_workers)
        dbg(f"[debug] scanning {len(pairs)} store(s) with up to {max_workers} thread(s)")
        logger.info(f"Scanning {len(pairs)} store(s) with up to {max_workers} thread(s)")

    def scan_store_pair(idx: int, sid: str, zc: str):
        """Scan a single (store, zip) with proxy rotation.

        Goal: maximize completion rate when some proxies are bad.
        - Each store will try multiple DISTINCT proxies (default 15) before giving up.
        - Proxies that repeatedly return HTTP 407 are blacklisted for the remainder of the run.
        """
        attempts = 0

        if not proxies_n:
            # No proxies: keep the original 3-attempt behavior.
            while attempts < 3:
                attempts += 1
                if args.debug:
                    dbg(f"[debug] store {sid} zip {zc} attempt {attempts} using proxy DIRECT")
                try:
                    status, body_raw = do_fetch(sid, zc, proxy=None, attempt=attempts)
                except Exception as e:
                    status, body_raw = 0, ""
                    if args.debug:
                        dbg(f"[debug] exception during product fetch for store {sid}: {e}")

                ok = (status == 200) and is_graphql_ok(body_raw)
                if ok:
                    try:
                        rec = parse_product_to_record(body_raw, sid, zc, args.item_id)
                        if rec is None:
                            continue
                        maybe_override_instore_stock(rec, sid, proxy=None, attempt=attempts)
                        store_sku = extract_store_sku(body_raw)
                        sku_ids = [store_sku] if store_sku else [args.item_id]
                        try:
                            _, ab_body_raw, ab_outcome = do_aislebay_fetch_checked(
                                sid, sku_ids, proxy=None, attempt=attempts
                            )
                            apply_aislebay_to_record(rec, ab_body_raw, ab_outcome)
                        except Exception:
                            pass
                        if args.debug:
                            dbg(f"[debug] scanned store {sid} zip {zc} OK")
                        return rec
                    except Exception:
                        pass
            if args.debug:
                dbg(f"[debug] giving up on store {sid} zip {zc} after {attempts} attempts")
            return None

        # Proxies enabled: try up to N distinct proxies for this store.
        max_tries = min(args.max_proxy_tries, proxies_n)

        tried = 0
        excluded = set()
        while tried < max_tries:
            proxy_str = pick_proxy(excluded)
            if proxy_str is None:
                break
            excluded.add(proxy_str)
            tried += 1
            attempts += 1

            if args.debug:
                dbg(f"[debug] store {sid} zip {zc} attempt {attempts} using proxy {proxy_str}")

            try:
                status, body_raw = do_fetch(sid, zc, proxy=proxy_str, attempt=attempts)
            except Exception as e:
                status, body_raw = 0, ""
                if args.debug:
                    dbg(f"[debug] exception during product fetch for store {sid}: {e}")

            # If the proxy is rejecting auth, blacklist it (after 2 hits) and move on.
            if status == 407:
                note_proxy_407(proxy_str)
                if args.debug and is_proxy_bad(proxy_str):
                    dbg(f"[debug] proxy blacklisted after repeated 407: {proxy_str}")
                continue

            ok = (status == 200) and is_graphql_ok(body_raw)
            if not ok:
                # Track failures so we deprioritize/cooldown noisy proxies that often yield 206 GenericError / timeouts.
                note_proxy_failure(proxy_str)
            else:
                note_proxy_success(proxy_str)

            if not ok:
                continue

            try:
                rec = parse_product_to_record(body_raw, sid, zc, args.item_id)
                if rec is None:
                    continue
                maybe_override_instore_stock(rec, sid, proxy=proxy_str, attempt=attempts)

                store_sku = extract_store_sku(body_raw)
                sku_ids = [store_sku] if store_sku else [args.item_id]

                try:
                    _, ab_body_raw, ab_outcome = do_aislebay_fetch_checked(
                        sid, sku_ids, proxy=proxy_str, attempt=attempts
                    )
                    apply_aislebay_to_record(rec, ab_body_raw, ab_outcome)
                except Exception:
                    pass

                if args.debug:
                    dbg(f"[debug] scanned store {sid} zip {zc} OK")
                return rec
            except Exception as e:
                if args.debug:
                    dbg(f"[debug] parse error store {sid} zip {zc}: {e}")
                continue

        # Last resort: try direct.
        #
        # Without this, configuring a proxy pool could only ever make /iteminfo
        # worse. Every proxy attempt above can fail on IP reputation alone --
        # measured against this gateway, 9 of 10 commodity datacenter proxies
        # answer 206 or 403 on every request while the identical request
        # succeeds direct -- and the loop then simply gave up. Observed exactly
        # that: 0 of 1 stores resolved with proxies.txt present, 1 of 1 with
        # --no-proxy. The browser path already had this fallback; the API path
        # did not.
        #
        # Set ITEMSEARCH_DIRECT_FALLBACK=0 where the host IP must never be used.
        if DIRECT_FALLBACK_ENABLED:
            attempts += 1
            if args.debug:
                dbg(f"[debug] store {sid} zip {zc} attempt {attempts} using proxy DIRECT (fallback)")
            try:
                status, body_raw = do_fetch(sid, zc, proxy=None, attempt=attempts)
            except Exception as e:
                status, body_raw = 0, ""
                if args.debug:
                    dbg(f"[debug] exception during direct fallback for store {sid}: {e}")

            if (status == 200) and is_graphql_ok(body_raw):
                try:
                    rec = parse_product_to_record(body_raw, sid, zc, args.item_id)
                    if rec is not None:
                        maybe_override_instore_stock(rec, sid, proxy=None, attempt=attempts)
                        store_sku = extract_store_sku(body_raw)
                        sku_ids = [store_sku] if store_sku else [args.item_id]
                        try:
                            _, ab_body_raw, ab_outcome = do_aislebay_fetch_checked(
                                sid, sku_ids, proxy=None, attempt=attempts
                            )
                            apply_aislebay_to_record(rec, ab_body_raw, ab_outcome)
                        except Exception:
                            pass
                        if args.debug:
                            dbg(f"[debug] scanned store {sid} zip {zc} OK via direct fallback")
                        return rec
                except Exception as e:
                    if args.debug:
                        dbg(f"[debug] parse error (direct fallback) store {sid} zip {zc}: {e}")

        if args.debug:
            dbg(f"[debug] giving up on store {sid} zip {zc} after {attempts} attempts")
        return None

    count = 0

    def run_curl_batch(batch_pairs: list[tuple[int, str, str]], *, pass_name: str):
        nonlocal count
        local_fail: list[tuple[int, str, str]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as ex:
            futures = {
                ex.submit(scan_store_pair, idx, sid, zc): (idx, sid, zc)
                for (idx, sid, zc) in batch_pairs
            }
            for fut in concurrent.futures.as_completed(futures):
                idx, sid, zc = futures[fut]
                try:
                    rec = fut.result()
                except Exception as e:
                    if args.debug:
                        dbg(f"[debug:{pass_name}] worker crashed store {sid}: {e}\n{traceback.format_exc()}")
                    local_fail.append((idx, sid, zc))
                    continue

                if rec is None:
                    local_fail.append((idx, sid, zc))
                    continue

                out_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                count += 1
        return local_fail

    with open(args.out_file, "w", encoding="utf-8") as out_f:
        # Pass 1
        initial_pairs = [(idx, sid, zc) for idx, (sid, zc) in enumerate(pairs)]
        failed_pairs = run_curl_batch(initial_pairs, pass_name="pass1")

        # Pass 2 (retry once)
        if failed_pairs:
            logger.info(f"Retrying {len(failed_pairs)} failed store(s) once...")
            failed_pairs = run_curl_batch(failed_pairs, pass_name="retry")

    out_path = Path(args.out_file).resolve()
    write_scan_artifacts(
        args=args,
        mode="api",
        started_at=scan_started_at,
        pairs=pairs,
        written_count=count,
        failed_pairs=failed_pairs,
    )
    if args.debug:
        dbg("==== RUN END ===================================================")
        dbg(f"utc_end={datetime.datetime.now(datetime.UTC).isoformat(timespec='seconds').replace('+00:00', 'Z')} wrote_results={count}")

    logger.info("Wrote %d result(s) to %s", count, out_path)
    sys.exit(0)


if __name__ == "__main__":
    try:
        main()
    except BrokenPipeError:
        pass
