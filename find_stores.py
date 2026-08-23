import csv
import json
import os
import random
import sys
import time
import uuid

import browser_identity
import requests

from proxy_utils import format_proxy_url, load_proxies

# Absolute, always. This script is launched as a subprocess by the bot, and a
# bare relative name only resolves while the process CWD happens to be the repo
# root -- which is not true under systemd or any other WorkingDirectory.
_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_FILE = os.path.join(_BASE_DIR, 'uszips.csv')
PROXIES_FILE = os.path.join(_BASE_DIR, 'proxies.txt')
CSV_FIELDS = [
    "zip", "lat", "lng", "city", "state_id", "state_name", "zcta",
    "parent_zcta", "population", "density", "county_fips", "county_name",
    "county_weights", "county_names_all", "county_fips_all", "imprecise",
    "military", "timezone"
]

# The native-app store search wants an app identity. These were a verbatim
# capture from one real iPhone, committed as literals. A DID is a persistent
# per-install identifier: publishing one hands anyone reading the source a
# stable handle tying every request this code makes back to a single physical
# device and the Home Depot account history behind it.
#
# Generated per process instead, the same way hd_headers.py already handles
# HD_X_USER_ID. Set the env vars only if you have a capture of your own that the
# gateway prefers; a fresh identity is the safer default.
NATIVEAPP_DID = os.getenv("HD_APP_DID") or str(uuid.uuid4()).upper()
NATIVEAPP_INSTALL_ID = os.getenv("HD_APP_INSTALL_ID") or uuid.uuid4().hex[:12]
NATIVEAPP_USER_AGENT = os.getenv("HD_APP_USER_AGENT") or (
    f"THDConsumer/7.40.0.3 (iPhone;iOS 18.1) DID:{NATIVEAPP_DID}"
)
# Session start, in milliseconds. The literal here used to be a fixed timestamp
# from the afternoon the headers were captured, which is not a thing a real app
# would ever send twice.
NATIVEAPP_SESSION_START = str(int(time.time() * 1000))

def get_random_proxy():
    """
    Pick one proxy at random, or None to go direct.

    This used to split each line on ':' and unpack into exactly four parts, so
    any line that was not host:port:user:pass raised ValueError -- which is not
    caught here and took the whole script down. Both documented formats break
    it: a bare `host:port` line, and every `#` comment line in the shipped
    proxies.txt.example. Parsing goes through the shared, tested pool loader
    instead, which handles all the supported forms and skips comments.
    """
    pool = load_proxies(PROXIES_FILE)
    if not pool:
        return None
    proxy_url = format_proxy_url(random.choice(pool))
    return {'http': proxy_url, 'https': proxy_url}


# Statuses that mean "this proxy is not going to work", as opposed to "the
# server answered". A commodity proxy pool produces these constantly: measured
# against this gateway, 9 of 10 datacenter proxies return 206 or 403 on every
# request while the identical request succeeds direct.
#
# 407 alone used to be the trigger, which missed every one of those. The
# request would break out of the retry loop carrying the proxy's 403 and the
# caller would report "request failed with status code: 403" -- with a working
# direct route sitting unused. Observed exactly that on /setzip once a real
# proxies.txt was present.
PROXY_FAILURE_STATUSES = frozenset({206, 401, 403, 407, 429, 502, 503, 504})


def _is_proxy_failure(status_code) -> bool:
    try:
        return int(status_code) in PROXY_FAILURE_STATUSES
    except (TypeError, ValueError):
        return True


def get_with_proxy_fallback(url, *, headers=None, params=None, json_payload=None):
    """
    Prefer a random proxy when available, but retry direct if the proxy is dead,
    blocked, or rejects the tunnel. ZIP/store lookup should not fail just
    because one proxy is unhealthy.
    """
    proxy_cfg = get_random_proxy()
    last_error = None
    for attempt_name, proxies in (("proxy", proxy_cfg), ("direct", None)):
        if attempt_name == "proxy" and not proxies:
            continue
        try:
            response = requests.get(
                url,
                headers=headers,
                params=params,
                json=json_payload,
                proxies=proxies,
                timeout=20,
            )
            if attempt_name == "proxy" and _is_proxy_failure(response.status_code):
                last_error = RuntimeError(f"Proxy returned {response.status_code}")
                continue
            return response
        except Exception as exc:
            # Deliberately broad: the proxy attempt can fail with a
            # requests exception, a curl_cffi exception, or a plain socket
            # error, and any of them should still let the direct attempt run.
            last_error = exc
            if attempt_name == "proxy":
                continue
            raise
    if last_error:
        raise last_error
    return requests.get(url, headers=headers, params=params, json=json_payload, timeout=20)

def get_coordinates(zip_code):
    try:
        with open(CSV_FILE, mode='r', newline='') as file:
            reader = csv.DictReader(file)
            for row in reader:
                if row["zip"].strip() == zip_code.strip():
                    return float(row["lat"]), float(row["lng"]), True
    except FileNotFoundError:
        print(f"CSV file '{CSV_FILE}' not found. It will be created.")

    print(f"ZIP code '{zip_code}' not found in CSV, looking up via API...")
    response = get_with_proxy_fallback(f"http://api.zippopotam.us/us/{zip_code}")
    if response.status_code == 200:
        data = response.json()
        place = data["places"][0]
        lat = float(place["latitude"])
        lng = float(place["longitude"])
        city = place["place name"]
        state_id = place["state abbreviation"]
        state_name = place["state"]
        new_row = {
            "zip": zip_code,
            "lat": lat,
            "lng": lng,
            "city": city,
            "state_id": state_id,
            "state_name": state_name,
            "zcta": "TRUE",
            "parent_zcta": "",
            "population": "",
            "density": "",
            "county_fips": "",
            "county_name": "",
            "county_weights": "",
            "county_names_all": "",
            "county_fips_all": "",
            "imprecise": "FALSE",
            "military": "FALSE",
            "timezone": ""
        }
        try:
            with open(CSV_FILE, mode='r', newline='') as file:
                reader = csv.reader(file)
                rows = list(reader)
                header_exists = len(rows) > 0
        except FileNotFoundError:
            header_exists = False

        with open(CSV_FILE, mode='a', newline='') as file:
            writer = csv.DictWriter(file, fieldnames=CSV_FIELDS)
            if not header_exists:
                writer.writeheader()
            writer.writerow(new_row)
        return lat, lng, False
    else:
        raise ValueError(f"ZIP code '{zip_code}' not found via API.")

def remove_unwanted_fields_rest(data):
    if "stores" in data:
        for store in data["stores"]:
            store.pop("storeHours", None)
            store.pop("toolRentalHours", None)
            store.pop("proDeskHours", None)
            store.pop("curbsidePickupHours", None)
    return data

def remove_unwanted_fields_graphql(data):
    try:
        stores = data["data"]["storeSearch"]["stores"]
        for store in stores:
            store.pop("storeHours", None)
            store.pop("toolRentalHours", None)
            store.pop("proDeskHours", None)
            store.pop("curbsidePickupHours", None)
    except KeyError:
        pass
    return data

def _post_graphql(url, headers, payload, proxies=None):
    """
    POST to a Home Depot GraphQL host through curl_cffi.

    The gateway checks the TLS fingerprint, not just the headers. ``requests``
    presents Python's handshake, so a POST from it returns 206 GenericError even
    with a byte-perfect Chrome header set -- verified directly. curl_cffi
    impersonates Chrome's handshake, which is what makes the request pass.

    Returns a requests-like object exposing ``.status_code``, ``.text`` and
    ``.json()`` so callers do not have to care which transport ran.
    """
    try:
        from curl_cffi import requests as cffi_requests
    except ImportError:
        # No curl_cffi: fall back so the caller still gets a response object,
        # but expect 206 from any TLS-checking host.
        return requests.post(url, headers=headers, json=payload, proxies=proxies, timeout=20)

    proxy = None
    if proxies:
        proxy = proxies.get("https") or proxies.get("http")

    return cffi_requests.post(
        url,
        headers=headers,
        json=payload,
        impersonate="chrome",
        proxies={"https": proxy, "http": proxy} if proxy else None,
        timeout=20,
    )


def find_nearest_stores(user_id, zip_code, output_path=None):
    lat, lng, found_in_csv = get_coordinates(zip_code)

    if found_in_csv:
        url = "https://nativeapp.homedepot.com/StoreSearchServices/v2/storesearch"
        params = {
            "type": "json",
            "key": "",
            "latitude": lat,
            "pagesize": "8",
            "storeType": "retail",
            "longitude": lng,
            "countryRegion": "US",
            "radius": "70"
        }
        headers = {
            "Host": "nativeapp.homedepot.com",
            "Accept": "application/json",
            "X-Nativeapp": NATIVEAPP_INSTALL_ID,
            "X-Emb-St": NATIVEAPP_SESSION_START,
            "Accept-Encoding": "gzip, deflate, br",
            "User-Agent": NATIVEAPP_USER_AGENT,
            "Accept-Language": "en-US,en;q=0.9",
            "X-Emb-Id": ""
        }
        response = get_with_proxy_fallback(
            url,
            headers=headers,
            params=params,
        )
        if response.status_code == 200:
            data = response.json()
            data = remove_unwanted_fields_rest(data)
            output_filename = output_path or f"store_search_output_{user_id}.json"
            with open(output_filename, "w") as f:
                json.dump(data, f, indent=4)
            stores = data.get("stores", [])
            return output_filename, stores
        else:
            raise Exception(f"Request failed with status code: {response.status_code}")
    else:
        url = "https://apionline.homedepot.com/federation-gateway/graphql?opname=storeSearch"
        headers = {
            "authority": "apionline.homedepot.com",
            "method": "POST",
            "path": "/federation-gateway/graphql?opname=storeSearch",
            "scheme": "https",
            "accept": "*/*",
            "accept-encoding": "gzip, deflate, br, zstd",
            "accept-language": "en-US,en;q=0.9",
            "content-type": "application/json",
            "dnt": "1",
            "origin": "https://www.homedepot.com",
            "priority": "u=1, i",
            "referer": "https://www.homedepot.com/",
            **browser_identity.client_hint_headers(),
            "sec-fetch-dest": "empty",
            "sec-fetch-mode": "cors",
            "sec-fetch-site": "same-site",
            "user-agent": browser_identity.DESKTOP_USER_AGENT,
            "x-api-cookies": json.dumps({"x-user-id": os.getenv("HD_X_USER_ID", str(uuid.uuid4()).upper())}),
            "x-cloud-trace-context": f"{uuid.uuid4().hex}{uuid.uuid4().hex[:16]}/{random.randint(1,2**63-1)};o=1",
            "x-current-url": "/l/store-locator",
            "x-debug": "false",
            "x-experience-name": "store-finder",
            "x-hd-dc": "origin",
            "x-thd-customer-token": ""
        }
        payload = {
            "operationName": "storeSearch",
            "variables": {
                "lat": str(lat),
                "lng": str(lng),
                "pagesize": "20",
                "storeFeaturesFilter": {
                    "applianceShowroom": False,
                    "expandedFlooringShowroom": False,
                    "wiFi": False,
                    "keyCutting": False,
                    "loadNGo": False,
                    "propane": False,
                    "toolRental": False,
                    "penske": False
                },
                "storeSearchInput": zip_code
            },
            "query": """
query storeSearch($lat: String, $lng: String, $storeSearchInput: String, $pagesize: String, $storeFeaturesFilter: StoreFeaturesFilter) {
  storeSearch(
    lat: $lat
    lng: $lng
    storeSearchInput: $storeSearchInput
    pagesize: $pagesize
    storeFeaturesFilter: $storeFeaturesFilter
  ) {
    stores {
      storeId
      name
      address {
        street
        city
        state
        postalCode
        country
        __typename
      }
      coordinates {
        lat
        lng
        __typename
      }
      distance
      services {
        loadNGo
        propane
        toolRental
        penske
        keyCutting
        wiFi
        applianceShowroom
        expandedFlooringShowroom
        largeEquipment
        kitchenShowroom
        __typename
      }
      storeHours {
        monday { open close __typename }
        tuesday { open close __typename }
        wednesday { open close __typename }
        thursday { open close __typename }
        friday { open close __typename }
        saturday { open close __typename }
        sunday { open close __typename }
        __typename
      }
      storeDetailsPageLink
      storeType
      proDeskPhone
      phone
      toolRentalPhone
      __typename
    }
    suggestedAddresses {
      name
      coordinates {
        lat
        lng
        __typename
      }
      __typename
    }
    __typename
  }
}
"""
        }
        response = None
        proxy_cfg = get_random_proxy()
        last_error = None
        for attempt_name, proxies in (("proxy", proxy_cfg), ("direct", None)):
            if attempt_name == "proxy" and not proxies:
                continue
            try:
                # Must go through curl_cffi: this host checks the TLS
                # fingerprint, and requests' handshake is not Chrome's, so a
                # plain POST returns 206 GenericError no matter how correct the
                # headers are. Verified directly.
                response = _post_graphql(url, headers, payload, proxies)
                if attempt_name == "proxy" and _is_proxy_failure(response.status_code):
                    last_error = RuntimeError(f"Proxy returned {response.status_code}")
                    response = None
                    continue
                break
            except Exception as exc:
                # Broad on purpose -- curl_cffi does not raise
                # requests.RequestException, so catching only that let a dead
                # proxy's connection error escape instead of falling back.
                last_error = exc
                if attempt_name == "proxy":
                    continue
                raise
        if response is None:
            if last_error:
                raise last_error
            raise RuntimeError("Store search request did not produce a response")
        if response.status_code == 200:
            data = response.json()
            data = remove_unwanted_fields_graphql(data)
            output_filename = output_path or f"store_search_output_{user_id}.json"
            with open(output_filename, "w") as f:
                json.dump(data, f, indent=4)
            stores = data.get("data", {}).get("storeSearch", {}).get("stores", [])
            return output_filename, stores
        else:
            raise Exception(f"GraphQL request failed with status code: {response.status_code}")

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python find_stores.py <user_id> <zip_code> [output_path]")
        sys.exit(1)

    user_id = sys.argv[1]
    zip_code = sys.argv[2]
    output_path = sys.argv[3] if len(sys.argv) >= 4 else None

    try:
        output_file, stores = find_nearest_stores(user_id, zip_code, output_path)
        print(f"Output saved to '{output_file}'")
        for store in stores:
            print(f"{store['storeId']}: {store['name']}")
    except Exception as e:
        print(f"Error: {e}")
