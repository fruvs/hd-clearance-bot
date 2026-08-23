# API Reference

This document describes every external API the bot talks to: how each call is
made, the data it returns, and the failure modes you should expect. None of
these are official or documented public APIs — they are the endpoints Home
Depot's own website and apps use, plus two free third-party services — so treat
them as unstable and rate-limited.

This is a reference for *what* is called. For *how* the transport layer decides
which client makes the call, and why that decision is the thing that determines
whether anything works at all, see **[ARCHITECTURE.md](ARCHITECTURE.md)**.

**Contents**

1. [Home Depot Federation Gateway (GraphQL)](#1-home-depot-federation-gateway-graphql)
   - [`searchModel` — catalog scan](#11-searchmodel--catalog-scan)
   - [`productClientOnlyProduct` — item details](#12-productclientonlyproduct--item-details)
   - [`mediaPriceInventory` — batch price/stock](#13-mediapriceinventory-mpi--batch-pricestock)
   - [`AisleBayInformationModel` — shelf location](#14-aislebayinformationmodel--shelf-location)
   - [`storeSearch` — stores by ZIP](#15-storesearch--stores-by-zip)
2. [Home Depot Native-App Store Search (REST)](#2-home-depot-native-app-store-search-rest)
3. [Zippopotam.us — ZIP → coordinates](#3-zippopotamus--zip--coordinates)
4. [api.ipify.org — which address a browser is using](#4-apiipifyorg--which-address-a-browser-is-using)
5. [Cross-cutting concerns](#5-cross-cutting-concerns)

---

## 1. Home Depot Federation Gateway (GraphQL)

The core data source. All product, price, stock and search data comes from a
single GraphQL endpoint, distinguished by an `opname` query-string hint:

```
POST https://www.homedepot.com/federation-gateway/graphql?opname=<operationName>
```

- **Base URL.** `hd_headers.py` defines `HD_API_BASE` and reads it from the
  environment, and `itemsearchworking.py`, `products.py` and `stockcheck.py`
  honour it. `hd_browser_api.py` and `hd_scan.py` hardcode the URL, so setting
  `HD_API_BASE` redirects most traffic but not all of it. Do not rely on it to
  point the whole bot somewhere else.
- **Method:** `POST`, body `application/json` with `operationName`, `variables`
  and `query`.
- **Headers.** Most callers build them with `build_desktop_headers()` in
  `hd_headers.py`: desktop Chrome UA, `sec-ch-ua*`, `x-experience-name`,
  `x-customer-type: B2B`, `x-customer-role: ADMIN`. Two do not.
  `itemsearchworking.py` and `hd_browser_api.py` assemble their own set and both
  send `x-hd-dc: beta` where `build_desktop_headers()` sends
  `x-hd-dc: origin`. The comment at `itemsearchworking.py:1148` calls `beta`
  critical for that path.
- **Auth:** none required for the data the bot reads. `HD_COOKIE`,
  `HD_X_THD_CUSTOMER_TOKEN` and `HD_SVOC_ID` are optional and anonymous is the
  default. See [§5](#5-cross-cutting-concerns) — the old advice that cookies
  cause 206s was wrong, and so is the opposite advice.
- **Transport:** `curl_cffi` with Chrome TLS impersonation, on every path by
  default. This is not one option among several: the gateway fingerprints the
  TLS handshake, and `httpx` and `requests` return 206 on every request because
  Python's handshake is not Chrome's. `HD_HTTP_TRANSPORT=curl` shells out to
  `curl` instead, kept as an escape hatch and for `--debug` tracing.

### 1.1 `searchModel` — catalog scan

**Used by:** `stockcheck.py` (the `/getdeals` stage-1 scanner) and proxy
validation. Defined at `stockcheck.py` (`SEARCH_URL`, `create_search_payload`).

**Purpose:** list the products under a category "nav-param" for a given store,
with pricing and stock — this is how a store's catalogue is swept for clearance
and penny signals.

**Request variables:**

| Variable | Meaning |
| --- | --- |
| `navParam` | Category facet, normalized to `N-<code>...Z1z175a5` (in-stock facet) |
| `storeId` | 4-digit store number |
| `storefilter` | `ALL` |
| `additionalSearchParams.multiStoreIds` | List of store IDs (defaults to `[storeId]`) |
| `startIndex`, `pageSize` | Pagination. `pageSize` is clamped to 24 and `startIndex` may not exceed 720 — both are gateway limits, not choices |

**Response shape** (`data.searchModel`):

```jsonc
{
  "searchReport": { "totalProducts": 480, "pageSize": 24, "startIndex": 0 },
  "products": [
    {
      "itemId": "100076375",
      "identifiers": { "itemId", "brandName", "productLabel", "storeSkuNumber", "canonicalUrl" },
      "media": { "images": [{ "url" }] },
      "info": { "productDepartment" },
      "dataSources": "...",
      "pricing": { "value", "original", "clearance": { "dollarOff", "percentageOff", "value" } },
      "fulfillment": { "anchorStoreStatusType",
        "fulfillmentOptions": [{ "services": [{ "locations": [
          { "type", "locationId", "inventory": { "quantity", "isInStock", "isOutOfStock" } } ] }] }] }
    }
  ]
}
```

`slim_product()` reads `identifiers.itemId` in preference to the top-level
`itemId`. `dataSources` is requested by both `searchModel` queries and read by
nothing — harmless, but do not assume a selected field is a used one.

`stockcheck.py` reads the products list through several tolerant paths
(`data.searchModel.products`, `...searchResults.products`,
`searchModelV2.products`) because the schema varies. `totalProducts` drives
pagination.

**Potential issues:**
- `searchReport.totalProducts` can be present while `products` is empty — that
  is what a blocked page looks like, not an empty category.
- Schema drift. If a field is renamed, parsing silently yields zero products,
  which is why the fixtures in `tests/fixtures/` exist.
- This is the heaviest caller by far, so it meets the most rejections.

### 1.2 `productClientOnlyProduct` — item details

**Used by:** `products.py` (`/getdeals` stage-2 enrichment),
`itemsearchworking.py` (`/iteminfo`, `/checkstock`), `hd_browser_api.py` (the
in-browser fallback) and `hd_scan.py`. Four copies of the query, already
drifted — see the known-debt note in
[ARCHITECTURE.md](ARCHITECTURE.md#known-debt).

**Purpose:** full detail for ONE item at a store — pricing including clearance,
fulfillment and stock, identifiers, and media.

**Request variables:** `itemId`, `storeId`, `zipCode`,
`isBrandPricingPolicyCompliant: true`, `loyaltyMembershipInput` (from
`HD_SVOC_ID`, blank = anonymous), and several `skip*` flags that trim the
response.

**Response shape** (`data.product`):

```jsonc
{
  "itemId": "332487917",
  "identifiers": { "brandName", "productLabel", "storeSkuNumber", "upc", "canonicalUrl" },
  "pricing": {
    "value": 68.92, "original": 99.00, "unitOfMeasure",
    "clearance": { "value", "dollarOff", "percentageOff", "unitsClearancePrice" }
  },
  "fulfillment": { "anchorStoreStatusType", "onlineStoreStatusType",
    "fulfillmentOptions": [{ "fulfillable", "type", "services": [{ "type",
      "locations": [{ "locationId", "inventory": { "isInStock", "quantity",
      "isOutOfStock", "isLimitedQuantity", "isUnavailable" } }] }] }] },
  "media": { "images": [{ "url", "type", "subType", "sizes" }] }
}
```

Image URLs contain a literal `<SIZE>` token. `products.py` and `stockcheck.py`
replace it with `400`; `itemsearchworking.py` replaces it with `1000` and also
handles the HTML-escaped `&lt;SIZE&gt;` form, which the gateway sometimes
returns instead.

**Potential issues:**
- **A null `pricing.clearance` is not nothing.** An item with no clearance block
  but `anchorStoreStatusType == "CLEARANCE"` is a penny-signal candidate and is
  kept, not discarded. This is the case the bot exists to find. (An earlier
  revision of this document said the opposite.)
- `value` and `original` can both be absent, in which case the card renders
  `N/A` rather than `$0.00`.
- A blocked response is not retried against the same route. A blocked status
  raises `TransportRefused`; the five-attempt loop in `products.py` covers
  transport-level exceptions — connection resets, timeouts — not rejections.

### 1.3 `mediaPriceInventory` (MPI) — batch price/stock

**Used by:** `products.py` (`fetch_mpi_merge`), `itemsearchworking.py`, and the
in-browser fallback in `hd_browser_api.py`. `itemsearchworking.py`'s copy
selects a considerably larger response than the one below, including
`onlineInventory`.

**Purpose:** top up stock and price for many items in one call, instead of one
`productClientOnlyProduct` per item.

**Request variables:** `itemIds: [String!]`, `storeId`,
`isBrandPricingPolicyCompliant`, `excludeInventory` (bool). Chunked:
`products.py` defaults to 25 items per call, and the bot passes
`--mpi-chunk 50` (`GETDEALS_PRODUCTS_MPI_CHUNK`), so the effective batch size
depends on who launched the scan.

**Response shape** (the subset `products.py` reads):

```jsonc
{ "data": { "mediaPriceInventory": { "productDetailsList": [
  { "itemId", "pricing": { "value" },
    "storeInventory": { "enableItem", "totalQuantity" } } ] } } }
```

Used to set the `MPI In Stock` field and filter out zero-stock items.

**Potential issues:** partial lists — not every requested `itemId` comes back,
and a missing one means "no answer", not "no stock". `storeInventory` is omitted
entirely when `excludeInventory=true`.

### 1.4 `AisleBayInformationModel` — shelf location

**Used by:** `products.py` (`fetch_aislebay`) and `itemsearchworking.py`, keyed
by `storeSkuNumber`. `opname=aislebay`.

**Request variables:** `storeSkuIds: [String!]`, `storeId`, `isPrimary`.
The two callers disagree on the last one: `products.py` sends `"false"`,
`itemsearchworking.py` sends `"true"` and uses a fragment-based query
(`SearchReportDetails`, `StoreSkusDetails`) that selects more than the shape
below.

**Response shape** (`products.py`'s selection):

```jsonc
{ "data": { "aislebay": { "storeSkus": [
  { "storeSkuId", "aisleBayInfo": { "invLocDescFriendly", "bay", "aisle" } } ] } } }
```

**Potential issues:** frequently empty — online-only items, or a store that has
not mapped the SKU. Skippable with `--no-aislebay`. Requires a valid
`storeSkuNumber` from a prior `productClientOnlyProduct` or `searchModel` call.

This endpoint also has a **known-degraded** answer that is not an error and not
an absence; see [§5](#5-cross-cutting-concerns).

### 1.5 `storeSearch` — stores by ZIP

**Used by:** `find_stores.py`, on the branch taken when the requested ZIP is
**not** present in the bundled `uszips.csv`. It is not a fallback for the REST
search in [§2](#2-home-depot-native-app-store-search-rest) — it is a different
branch of the same function, chosen by whether the ZIP resolves locally.

**Endpoint:** `POST https://apionline.homedepot.com/federation-gateway/graphql?opname=storeSearch`

Note the host. This is the one operation that does not go to
`www.homedepot.com`, and it ignores `HD_API_BASE` entirely.

**Request variables:** `storeSearchInput` — the ZIP as a string. Headers include
`authority: apionline.homedepot.com` and `x-hd-dc: origin`.

**Response:** `data.storeSearch.stores[]`, the same store objects the REST
search returns.

**Potential issues:** a second host means a second bot-management posture; this
path can be refused while `www.homedepot.com` is working, and vice versa.
Because `uszips.csv` ships with 33,786 US ZIPs, this branch is rarely taken —
which also means it is rarely exercised and the first to rot.

---

## 2. Home Depot Native-App Store Search (REST)

**Endpoint:** `GET https://nativeapp.homedepot.com/StoreSearchServices/v2/storesearch`
**Used by:** `find_stores.py` (`/findstores`, `/start`, and store resolution for
scans), whenever the ZIP **is** in `uszips.csv`.

**Request:** query params `latitude`, `longitude`, `radius` (70 mi),
`pagesize` (8), `storeType=retail`, `countryRegion=US`, `type=json`.

It also sends a native-app identity: `X-Nativeapp`, `X-Emb-St`, and a
`THDConsumer/...` User-Agent carrying a `DID:` device identifier. **These are
generated per process, not captured constants.** A DID is a persistent
per-install identifier, so a literal committed to source would tie every request
the code makes back to one physical phone. `HD_APP_DID`, `HD_APP_INSTALL_ID` and
`HD_APP_USER_AGENT` override them if you have a capture of your own.

**Response:** JSON with a `stores[]` array; each store carries `storeId`,
`name`, `phone` and an `address` object (`street`, `city`, `state`,
`postalCode`, `county`). The code strips the hours fields (`storeHours`,
`toolRentalHours`, …).

**Potential issues:**
- The app header values are a plausible-looking invention, not a real app
  handshake. If Home Depot starts checking them against issued installs, this
  path stops working and nothing header-side fixes it.
- Returns at most `pagesize` stores within `radius`; a sparse area returns
  fewer, and `/findstores` will show fewer than eight.

---

## 3. Zippopotam.us — ZIP → coordinates

**Endpoint:** `GET http://api.zippopotam.us/us/<zip>`
**Used by:** `find_stores.py`, only when a ZIP is **not** already in
`uszips.csv`. Free, no auth.

**Response:**

```jsonc
{ "places": [ { "latitude", "longitude", "place name",
                "state", "state abbreviation" } ] }
```

The result is appended to the local ZIP cache so the lookup happens once.

**Potential issues:** the URL is hardcoded `http://` with no override, and the
request goes out through a random proxy from `proxies.txt` like everything else
— so a plaintext request to a third party carries whatever your proxy provider
can see. It is a ZIP code, not a secret, but it is worth knowing. The service is
occasionally down and only resolves valid US ZIPs; an invalid one raises
`ValueError`. Because `uszips.csv` ships with the repo, this path is rarely hit.

---

## 4. api.ipify.org — which address a browser is using

**Endpoint:** `GET https://api.ipify.org?format=json`
**Used by:** every browser-mode worker, in `stockcheck.py` (all three browser
backends) and `products.py`, as the first navigation after the browser starts.

**Purpose:** confirm which exit address the browser actually got before any
Home Depot request is made. A browser launched with a proxy that silently failed
to apply looks identical to one that worked, right up until the whole run is
attributed to the host's own address — which is a consumable resource
(see [ARCHITECTURE.md](ARCHITECTURE.md)).

**Response:** `{"ip": "203.0.113.7"}`.

**Potential issues:** it is a third party in the hot path of every browser
start. A failure here is logged and does not abort the run; the cost is that the
run proceeds without knowing its own address.

---

## 5. Cross-cutting concerns

**`206 GenericError` is an identity failure, not an IP one.** Home Depot's
gateway answers HTTP **206** with a body like
`{"data":{"GenericError":null},"error":[{"message":"Generic errors"}]}`. It is
the dominant failure mode for every operation above, and for a long time this
document blamed it on IP reputation. Measured, that is wrong: the cause is a
mismatch between the declared Chrome version in `User-Agent` and `sec-ch-ua` and
the TLS fingerprint `curl_cffi` presents. Matching them returned 200 on 3/3
attempts; every mismatch returned 206 on 3/3.
[ARCHITECTURE.md](ARCHITECTURE.md) has the measurement table and the second-order
effect, which is that the gateway appears to score the *(source IP, identity)*
pair rather than either alone.

Practically: when everything starts failing at once, run `make check-identity`
before touching the proxy pool. It is free, and it is the explanation that
produces a sudden total failure across every route including DIRECT.

**206 is not the only rejection.** Three sets in the code decide what counts,
and they are not identical:

| Constant | Value | Where |
| --- | --- | --- |
| `BLOCKED_STATUSES` | `{206, 401, 403, 407, 429}` | `stockcheck.py` |
| `ENRICH_BLOCKED_STATUSES` | `{206, 401, 403, 407, 429}` | `products.py` |
| `PROXY_FAILURE_STATUSES` | `{206, 401, 403, 407, 429, 502, 503, 504}` | `find_stores.py` |

`find_stores.py` additionally treats the 5xx family as a route failure, because
a store lookup has a working direct route to fall back to and no reason to wait.

**A blocked route is cooled down before it is quarantined.**
`GENERICERROR_206_DISABLE_THRESHOLD` defaults to **6** consecutive hits, and
`GENERICERROR_206_COOLDOWN_SECS` to 240. An earlier revision of this document
said the threshold was 1; it was, and a pool of ordinary quality retired every
route mid-scan as a result. Raise it rather than lower it. DIRECT is never
quarantined.

**Proxies are not required, and commodity proxies do not work.** This is the
reverse of what this document used to say. Measured with a known-good identity:
a 10-IP Webshare datacenter pool scored 0/10, a 20,000-session Webshare
residential pool scored ~0.3%, and DIRECT scored 5/5. Running with no proxies is
a supported configuration and every scan path degrades to direct on its own.
What proxies buy you is not access but *capacity* — a single `/getdeals` against
the full catalogue is on the order of ten thousand requests, and the host's own
address is consumable.

**Cookies are optional in both directions.** Stripping the Akamai set, the
PerimeterX set, or all 35 cookies changed nothing once the declared version
matched the fingerprint. But the browser fallback does the opposite on purpose:
it harvests fresh Akamai cookies and fetches with `credentials: 'include'`,
because a real browser session has them and a browser that does not is the
anomaly. Neither "cookies help" nor "cookies hurt" is the rule; consistency is.

**`AisleBayInformationModel` has a degraded answer that looks like data.** It
intermittently returns HTTP 200 with `data` present, no `errors`, and an empty
`storeSkus` — but *without* the `searchReport` block a genuine empty answer
carries. Roughly half of identical requests came back that way in measurement.
`classify_aislebay_response()` uses the missing `searchReport` as the tell and
retries. Records carry `AisleBay.Status` of `ok`, `none` (really has no aisle)
or `unavailable` (never got an answer). **Treat `unavailable` as missing data,
not as an absence** — conflating the two is how a quarter of scanned records
ended up claiming no shelf location.

**Nothing here is contractual.** Field renames and shape changes show up as
silent zero-result parses, which is why the code uses tolerant multi-path
extraction throughout and why `tests/fixtures/` holds real captured responses.
When a shape changes, re-capture the fixture; do not loosen the assertion.

**No rate limits are published.** Tune `GETDEALS_STOCKCHECK_CONCURRENCY` and
`GETDEALS_STOCKCHECK_PER_PROXY_RPS` to your pool's quality and expect to back
off when the rejection rate climbs.
