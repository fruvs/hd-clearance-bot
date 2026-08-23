# Architecture

How this project is put together, and — more importantly — **which parts you
cannot safely move**. Read the constraints section before any refactor.

---

## Process model

One supervisor process, three daemon threads, and short-lived scanner
subprocesses:

```
main.py  (supervisor: PID/lock files, fd limits, crash log, signal handling)
 ├── thread: FlaskServer       (flask_app.py — dashboard, OAuth, admin panel)
 ├── thread: FlaskWatchdog     (restarts Flask when /ready stops answering)
 ├── thread: WatchlistWatchdog (restarts the bot when the tick heartbeat stalls)
 └── main:   Discord           (bot.py — slash commands, watchlist, auto-deals)
                │
                │  subprocess.Popen([sys.executable, <script>, ...])
                ▼
      itemsearchworking.py   one item across many stores
      stockcheck.py          store catalogue scan → signals
      products.py            enrich signals → Discord cards
      find_stores.py         nearest stores for a ZIP
      restart.py / shutdown.py
```

Flask runs as a daemon thread so it dies with the bot. The scanners are separate
**processes**, not imports.

**Two things launch scanners, not one.** `bot.py` is the main one and goes
through `scan_scheduler`. `flask_app.py` also spawns `itemsearchworking.py` and
`find_stores.py` directly, via `run_managed_subprocess` — so the web `/iteminfo`
path sits *outside* the capacity gate and the in-flight dedupe described below.
A crowd arriving through the dashboard is not collapsed the way a crowd arriving
through Discord is.

**One loop scans without being asked.** `bot.auto_deals_loop` runs hourly and
spawns `stockcheck.py` for ten rotating stores per cycle, hunting items marked
down to the same percentage at several separated stores. It is the only source
of gateway traffic nobody requested, which is why it is off unless
`AUTO_DEALS_ENABLED=1`.

## Why subprocesses

It looks like over-engineering; it isn't. Each scanner:

- runs a browser-automation fallback that leaks memory and file descriptors, so
  a crash or a wedged Chrome is contained and reaped rather than taking the bot
  down with it
- is CPU- and network-heavy, so it escapes the GIL for free
- can be killed on a timeout, which you cannot do to a thread
- gets a fresh `HD_X_USER_ID` per process, which is deliberate: concurrent scans
  should not share a fingerprint. Note the variable is the *override*, not the
  mechanism — `hd_headers.py` generates a UUID only when `HD_X_USER_ID` is
  unset, so setting it in `.env` does the opposite of what its name suggests and
  gives every process one shared identity

`scan_scheduler.py` and `browser_capacity.py` decide how many may run at once
based on live CPU/RAM, and dedupe identical scans by normalising away
user-specific flags.

---

## Constraints — read before refactoring

### 1. The scanners are launched by filename. Do not move them.

`bot.py` spawns them from roughly eighteen call sites using paths built from
`config.BASE_DIR`. Moving these modules into a package directory (`hdbot/`,
`src/`, …) breaks every one of those launches **at runtime**, when a Discord
command is invoked. No import check, and no test that only imports modules,
will catch it.

If you ever do move them, `tests/test_cli_contract.py` is the thing to run — it
asserts each script exists at the repo root and still accepts every flag its
caller passes.

Always resolve script paths through `config.script_path()`. Bare relative names
work only while the process CWD happens to be the repo root, which is not true
under systemd or any other working directory.

That rule is not yet universal, and the guard does not say so:
`tests/test_cwd_independence.py` reads `bot.py`, while `flask_app.py` still
launches `find_stores.py` by bare relative name. It works only because that one
call passes `cwd=BASE_DIR`. Treat it as the exception that proves the rule
rather than as permission.

### 2. The CLI flags are a real API.

The argument surface of each scanner is an internal contract with `bot.py`.
Renaming `--store-id` is not a local change; it is a breaking API change with
callers you have to update in the same commit. `tests/test_cli_contract.py`
pins the flags — but it is a hand-maintained list, and it currently covers 26 of
the 34 that `bot.py` actually passes, including exactly one of the nine that
reach `products.py`. Add the flag to that list in the same commit you add it to
the call site; the test cannot notice one you did not tell it about.

### 3. Flask endpoint names are referenced from templates.

`templates/base.html` calls `url_for('admin.index')`. Renaming a view function
changes its endpoint and breaks rendering at request time. Pin `endpoint=` when
renaming. A test resolves every `url_for()` found across the templates.

### 4. `config.py` raises at import time.

It raises `ValueError` when `TOKEN`, `PORT` or `BASE_URL` are unset, and almost
everything imports it — so without those set, most of the codebase is not
importable at all. `tests/conftest.py` sets placeholders. This is worth fixing
eventually (lazy validation, or validate in `main()`), but it is load-bearing
for how tests bootstrap today.

### 5. One owner per component `custom_id`.

Discord component interactions do not have a single dispatch path. discord.py's
`parse_interaction_create` hands a component click to the view store **and then**
dispatches `on_interaction` — which reaches both an `@bot.event` override and
every `@bot.listen` listener. They stack; they do not compete. A button with a
callback on its `View`, a router listening on `on_interaction`, and an
`on_interaction` override all fire, and the click runs three times.

So the views here carry `custom_id`s and no callbacks, and
`_route_component_interactions` is the only handler. That also survives a
restart, which a `View` instance does not. `tests/test_component_dispatch.py`
asserts exactly one caller for each click's handler.

The same file pins a second thing that has no import-time symptom: discord.py
binds an item callback as `(view, interaction, item)`. A callback declared
`(self, button, interaction)` type-checks, imports cleanly, and raises
`AttributeError` on every click.

### 6. The browser runs headed, so a headless host needs a display.

`nodriver` launches Chrome headed on purpose: headless Chrome announces itself
in the User-Agent as `HeadlessChrome`, and Akamai reads the headless signal. A
container or a bare systemd host has no display, so Chrome either fails to start
or falls back to headless and wears the label.

`docker-entrypoint.sh` exists for this one reason — it brings up Xvfb on `:99`
and waits for the socket before handing over. A bare-metal deployment has to
supply `DISPLAY` itself. This is also why `docker exec` into a running container
cannot run a browser scan unless you pass `-e DISPLAY=:99`: the bot process has
it, your shell does not.

### 7. Response parsers are contracts against a live API.

`tests/fixtures/` holds real gateway responses. When Home Depot changes a shape,
**re-capture the fixture**; do not loosen the assertion. The fixtures are the
early-warning system for schema drift.

---

## Data flow

**`/getdeals` — scan one store**

```
bot.py → result_cache      finished result for this store still fresh? serve it
       → scan_scheduler    (capacity gate, in-flight dedupe)
       → stockcheck.py     searchModel over the store's category nav-params
                           → <run>.signals.jsonl  [{itemId, type}]
       → products.py       productClientOnlyProduct + mediaPriceInventory
                           + AisleBayInformationModel per signal
                           → enriched cards → Discord embeds
```

Two things in that pipeline are easy to miss.

**The catalogue is pruned by default.** `nav_params.txt` holds all 8,615
category params; the scan uses `nav_params.pruned.txt` (757) when it exists,
falling back to the full list when it does not. `NAVPARAMS_PATH` overrides.
Auto-deals narrows further, to the 171 durable-goods families in
`nav_params.autodeals.txt`.

**Exit code 3 means blocked, not empty.** Both scanner phases distinguish "this
store has no clearance" from "we were refused", and `bot.py` retries the whole
phase in browser mode on the second. Collapsing them is how a refused scan used
to surface as "No Clearance Items Found" — after charging the user a weekly
quota slot for it.

**`/iteminfo` — one item, many stores**

```
bot.py → itemscan_cache      state and nationwide scans cached per state
       → itemsearchworking.py
           API-first: curl_cffi + Chrome TLS impersonation
           unresolved store/ZIP pairs → browser fallback
           → JSONL results + summary
```

The browser fallback is opt-out rather than opt-in on the paths that matter:
`ITEMINFO_BROWSER_FALLBACK` defaults to 1, and the Check Stock button retries
its unresolved pairs through the browser automatically. Single-store lookups are
never cached — cheapest scan there is, and the one people run standing in the
aisle.

**The Check Stock button** runs the same script once for all eight stores via
`--pairs-file`, then retries only the pairs the API could not resolve, with a
single browser. It used to be eight subprocesses.

**Watchlist monitoring** runs on a bot-side interval, reusing the
`itemsearchworking` path and notifying by DM on price drops.

---

## The transport layer

This is the part that actually decides whether anything works.

| Transport | Result against the gateway |
| --- | --- |
| `requests` / `httpx` | **206 GenericError** — always |
| plain `curl` | **depends on the build** — see below |
| `curl_cffi` with Chrome impersonation | **200**, when the identity is accepted |
| browser automation (`nodriver`, undetected-chromedriver) | the path that keeps working when it is not |

That last row has been promoted from "fallback" in practice.
`transport_health.py` persists a per-phase circuit breaker: after consecutive
blocked runs it sends the next request straight to the browser and skips the API
attempt entirely, re-probing periodically. API-first is right while the API
works and is pure latency while it does not, and which of those is true changes
over hours, not releases — so the order is remembered rather than hardcoded.

The gateway fingerprints the TLS handshake, so the library that opens the
connection decides whether the request works. No header set rescues a client
whose handshake is not Chrome's. `curl_cffi` is load-bearing, not an
optimisation.

**Plain `curl` is not a stable answer, in either direction.** An earlier
revision of this document recorded "403 — always", from a `curl` linked against
OpenSSL. Re-measured 2026-08 on macOS, `curl` 8.7.1 built on
SecureTransport/LibreSSL returned **200** on the same request. Both results are
real: `curl` presents whatever JA3 its TLS backend produces, and that varies by
build. Depending on it means the scanners work on a developer's laptop and fall
back to the expensive browser path on a Linux server — with nothing in the logs
naming the cause.

So `curl` is kept only as an escape hatch (`HD_HTTP_TRANSPORT=curl`) and for
`--debug`, which needs `curl -v --trace-ascii`. Every scanner now defaults to
`curl_cffi`; `tests/test_transport.py` pins that, and pins that
`HD_HTTP_TRANSPORT` is read exactly once per module — `products.py` read it
twice with two different defaults, so the two disagreed about which transport
was live and the loser's branch was unreachable.

`curl_cffi` is also substantially faster than shelling out, which forks a
process per request and then runs it on asyncio's default thread pool — capped
at `min(32, cpu+4)` no matter what `--concurrency` says, and `/getdeals` asks
for 160. Measured at 48-way concurrency: 31.7 req/s via `curl` subprocesses,
72.4 req/s via `curl_cffi`'s `AsyncSession`.

Three things must agree or the request is self-inconsistent in a way no real
browser is:

1. the `User-Agent` string
2. the `sec-ch-ua` client hints
3. the TLS fingerprint `curl_cffi` presents

`browser_identity.py` is the single source for all three. When you bump
`curl_cffi`, update `CHROME_MAJOR` to match its `DEFAULT_CHROME` — a test fails
when they diverge.

### This is what `206 GenericError` actually was

Measured 2026-08, cookieless, from a single residential IP with no proxy.
`curl_cffi` 0.15.0 impersonates `chrome146`, so that is the TLS fingerprint on
the wire. Varying only the declared version in the headers:

| Declared UA / `sec-ch-ua` | Result |
| --- | --- |
| 146 / 146 (matches TLS) | **200 OK** — 3/3 |
| 144 / 144 | 206 GenericError — 3/3 |
| 120 / 120 | 206 GenericError — 3/3 |
| 146 / 131 (UA and hint disagree) | 206 GenericError — 3/3 |

Confirmed across `productClientOnlyProduct`, `searchModel` and
`mediaPriceInventory`, and across two different stores: every matched request
succeeded, every mismatched one returned 206.

So the 206 was **not** rate limiting, not IP reputation, and not stale cookies.
It was the declared Chrome version disagreeing with the TLS handshake, and the
six hardcoded versions scattered through the codebase guaranteed a mismatch on
most paths. The old README's advice to avoid cookies was treating a symptom.

### Two fingerprint contexts, opposite rules

This is the part that is easy to get backwards. There are two kinds of request
in this codebase and they need *different* versions:

| Context | Who makes the TLS handshake | Correct identity |
| --- | --- | --- |
| HTTP via `curl_cffi` | curl_cffi's impersonation | `browser_identity.DESKTOP_USER_AGENT` — matches `CHROME_MAJOR` |
| A launched Chrome | the real browser binary | `browser_identity.local_chrome_user_agent()` — matches the installed version, or **no override at all** |
| Plain `requests` / `curl` | Python / curl | *no valid answer* — the handshake is not Chrome's, so 403/206 regardless |

Overriding a launched browser's User-Agent to the curl_cffi version recreates
the same mismatch pointed the other way: the binary here is Chrome 151, and the
browser paths used to claim 144. When the local version cannot be detected,
`local_chrome_user_agent()` returns `None`, which means *omit the flag* — an
untouched browser is self-consistent by construction.

The third row is why `hd_scan.py` cannot work as written: it sends `requests`
at a TLS-checking host, and no header set fixes that. Verified directly — a
byte-perfect Chrome 146 header set over `requests` still returned 206, while
the same headers over `curl_cffi` returned 200.

Two practical consequences:

- **Cookies are not required for this API path.** A cookieless request with a
  consistent identity returns 200. Stripping the Akamai cookies, the
  PerimeterX cookies, or all 35 cookies made no difference once the version
  matched.
- **`CHROME_MAJOR` is the single highest-consequence constant in the repo.**
  Getting it wrong does not degrade throughput; it takes the API to zero.

### The identity is scored, and it interacts with the source IP

The section above says the declared version and the TLS fingerprint must agree.
That is true and it is the first thing to check. It is not sufficient.

Measured 2026-08-20 over roughly three hours of heavy testing from one address,
sweeping all 16 profiles curl_cffi offers after each change:

| Time | Identities returning 200 |
| --- | --- |
| start | `chrome146` — hundreds of successful requests |
| +90 min | only `chrome131`; 146 returned 206 on every attempt |
| +100 min | only `chrome120`; 131 now 206 |
| +105 min | none |

At the `chrome131` point this was reproducible through the real scanner on the
same three nav params: **758 products and 4 clearance signals with 131, 0 of 3
first pages with 146.** So the identity genuinely mattered at that moment.

But the endpoint of the sequence is that *no* identity worked, which rules out a
simple "some fingerprints are allowed" model. The behaviour is consistent with
the gateway scoring the **(source IP, identity)** pair: a heavily-used
combination degrades, a not-recently-used identity gets a brief pass, and once
the address itself is sufficiently penalised nothing rescues it.

Two things follow, and neither is "use version N":

- **Do not pin a version out of a single measurement.** The default tracks
  curl_cffi's `DEFAULT_CHROME`. An earlier revision of this file recommended
  131; that was a snapshot of a moving target and has been removed.
- **When everything starts returning 206 at once, sweep the identity before
  concluding the proxies are dead.** It is free, and it is the cheaper of the
  two explanations to test:

  ```
  make check-identity
  ```

The other half of that lesson is about capacity, not configuration: **the host's
IP is a consumable resource.** Three hours of testing exhausted one. A
`/getdeals` against the full 8,615-param catalogue is ~9,500 requests; against
the 757-param pruned list it defaults to, roughly an order of magnitude fewer. Direct-only is fine for `/iteminfo`, `/start`
and the watchlist; it is not a sustainable answer for catalog scans.

`CHROME_MAJOR` moves the User-Agent, the `sec-ch-ua` hints and the impersonated
TLS profile together, via `browser_identity.impersonate_target()`. It used to be
two independent env vars, which is an invitation to set one and forget the
other — and forgetting produces exactly the mismatch that returns 206.
`HD_CFFI_IMPERSONATE` still overrides, for pinning a profile deliberately.

The test guarding this deliberately does **not** assert
`CHROME_MAJOR == DEFAULT_CHROME`; it asserts that the version we declare matches
the profile we actually send, so the knob stays turnable.

### Proxies: the *other* cause of 206

There are two distinct reasons this API returns `206 GenericError`, and they
need opposite fixes. Confusing them wastes a lot of time.

| Symptom | Cause | Fix |
| --- | --- | --- |
| Every route fails, **DIRECT included** | Identity — either the declared version disagrees with the TLS fingerprint, or that fingerprint has been retired | `make check-identity`, then set `CHROME_MAJOR` |
| Proxied routes fail, **DIRECT works** | IP reputation — the gateway knows that address | Nothing header-side. Replace the proxy. |

Always rule out the identity first: it is free, and it is the one that produces
a sudden *total* failure across every route at once.

`check_proxies.py` distinguishes them by always probing DIRECT alongside the
pool, and prints which one you have. Run it before debugging anything else:

```
make check-proxies                  # or: python check_proxies.py --attempts 5
python check_proxies.py --prune-to proxies.txt
```

**Commodity proxies do not work against this gateway — datacenter or
residential.** Measured 2026-08, all with a known-good identity so the
fingerprint is not the variable:

| Pool | Result |
| --- | --- |
| Webshare free tier, 10 shared **datacenter** IPs | 0/10 — hard 403s |
| Webshare **rotating residential**, 20,000 sessions, 3,000 sampled | ~0.3% usable; 35% of sessions failed to connect at all |
| **DIRECT** | 5/5 |

The residential exits are genuine consumer addresses (Comcast, AT&T, Verizon —
verified via an IP echo, and the normalized JA3 through the gateway is
byte-identical to direct, so the proxy is not mangling the handshake). They are
blocked because large commercial residential pools are themselves catalogued by
bot-management vendors, not because of anything in the request.

Blocking is per-exit-IP and sticky: a session that works keeps working, so a
pool *can* be pruned rather than abandoned (`check_proxies.py --prune-to`). At
0.3% yield that means probing ~20,000 sessions to recover ~66 routes, which is
rarely worth it.

Because that is the *normal* condition, every scan path has to survive it, and
three of them did not:

- `ProxyPool.disable()` was permanent for the run, so a pool this bad retired
  every route and `next()` raised `RuntimeError("No available routes")`
  mid-scan. Disabling is now a quarantine that expires (`PROXY_REVIVE_SECS`,
  backing off per offence), DIRECT is never quarantined, and an all-quarantined
  pool early-revives a route on probation rather than killing the scan.
- `itemsearchworking` tried up to `--max-proxy-tries` proxies and then gave up
  without ever trying DIRECT — only the browser path had that fallback. So
  *configuring* proxies made `/iteminfo` strictly worse: 0/1 stores resolved
  with a pool present, 1/1 with `--no-proxy`.
- `find_stores` fell back to DIRECT only on 407, so a proxy answering 403 or
  206 aborted the lookup with a working direct route sitting unused.

`/getdeals` passes `--proxy-only`. When validation leaves too few healthy
routes that now degrades to DIRECT with a loud warning rather than aborting,
because aborting surfaces to the user as "No Clearance Items Found" *and*
charges them a weekly quota slot. `PROXY_ONLY_STRICT=1` restores the abort for
deployments where never touching the host IP matters more than completing the
scan.

One subtlety worth keeping: when validation condemns the whole pool, the
condemned proxies are **dropped**, not kept alongside DIRECT. DIRECT is
fallback-only by default (`DIRECT_FALLBACK_ONLY`), so it is chosen only when no
proxy route is *ready* — and a freshly-loaded dead proxy counts as ready until
it has failed and been cooled down. Keeping them meant every request spent its
retries on routes already proven dead and never reached the one that works;
observed as 2/2 first pages failing with DIRECT idle in the pool.

### Known-degraded responses

`AisleBayInformationModel` intermittently returns HTTP 200 with `data` present,
no `errors`, and an empty `storeSkus` — but *without* the `searchReport` block
that a genuine empty answer carries. Roughly half of identical requests came
back that way in measurement.

`classify_aislebay_response()` uses the missing `searchReport` as the tell and
retries. Records carry `AisleBay.Status`: `ok`, `none` (really has no aisle) or
`unavailable` (never got an answer). **Treat `unavailable` as missing data, not
as an absence** — conflating the two is how a quarter of scanned records ended
up claiming no location.

---

## Load: what happens when a crowd arrives

The interesting failures here only appear under concurrency, which is why they
survived so long — one user at a time, every path looks correct.

**The thundering herd is the design case.** A crowd all running `/getdeals` on
the same store is the load this sees in practice, and collapsing it is the most
valuable thing `scan_scheduler` does. `--user-id` is deliberately stripped from
the cache key so those requests share one scan.

That is also where the worst bug lived. `stockcheck` and `products` name their
output files *from* `--user-id`, and artifact replay only understood
flag-derived paths (`--out`, `--summary-out`, `--failed-pairs-out`). So
followers received the leader's `returncode 0` but never its **files**, and
`/getdeals` read that as "No Clearance Items Found" — after charging a weekly
quota slot. Simulated with 50 users on one store: **49 of 50** got
success-with-no-data. Callers now declare non-flag outputs via
`submit(output_paths=...)`, replayed by position, and it is 50 of 50.
`tests/test_scheduler_load.py` pins both the symptom and the mechanism.

**Subprocess supervision has its own thread pool.** It used to run on asyncio's
default executor — capped at `min(32, cpu+4)` and shared with discord.py and
the watchlist batch path — while holding its thread for the entire scan.
`stockcheck`'s timeout budget is an hour, so a burst of `/getdeals` could pin
every default-executor thread for a very long time and starve unrelated work.
It also meant the scheduler's `worker_count` was unreachable: 20 workers queued
behind 14 threads on a 10-core box. `utils._subproc_executor` is sized from
`SCAN_SCHEDULER_WORKERS`; a test asserts it is never narrower.

**Child pipes are drained, always.** The supervision loop polls `proc.poll()`
and samples memory; it does not read stdout/stderr. Without a drainer a scanner
writing more than one 64 KiB pipe buffer blocks in `write()` until the timeout
fires. Measured: a child writing 2 MB returned `rc=-15`, `timed_out=True` and
exactly 65536 bytes of output — after burning the full timeout. Every scanner
here logs progress, so this was the ordinary case. Retention is capped at
256 KiB of head+tail with the drop marked.

**Watchlist ticks scan each item once, not once per watcher.** Twenty people
watching one item used to cost twenty identical scans every ten minutes.
Batching keeps every row for one `(item, store)` together so they collapse onto
one scan via in-flight dedup, while each row still produces its own
notification.

Per-user bounds that stop one user monopolising things: `/getdeals` allows one
in-flight request per user (`active_getdeals`) behind a 75-slot queue that
rejects when full; the scheduler caps `SCAN_MAX_JOBS_PER_USER` (4); and
`browser_capacity` caps browser slots per user and globally against live
CPU/RAM.

Those three are concurrency caps, and four jobs at a time forever is still
unlimited. `scan_limits.py` is the actual rate limit: a sliding window in SQLite
over `/checkstock` and `/watch` and their DM buttons — ten seconds apart,
20/hour, 80/day for the first; fifteen seconds, 15/hour, 50/day for the second.
A slot is claimed when the request is accepted rather than when it completes,
because holding the queue open is otherwise the cheapest way to spam; refusals
are not recorded, so impatient clicking cannot extend your own cooldown. It
lives in the database rather than in memory because redeploys are frequent and
an in-memory ledger that resets on restart is close to no limit at all.

---

## Module map

Every top-level module, largest first. Line counts are `wc -l` and will drift;
the point of listing them is that nothing here is missing from the map.

| Module | Lines | Role |
| --- | ---: | --- |
| `bot.py` | 7,039 | Discord commands, watchlist, queueing, auto-deals loop |
| `stockcheck.py` | 4,791 | Catalogue scanner (`searchModel`) |
| `flask_app.py` | 3,609 | Web dashboard, OAuth, admin |
| `products.py` | 3,000 | Signal enrichment |
| `itemsearchworking.py` | 2,714 | Single-item multi-store lookup |
| `hd_browser_api.py` | 1,951 | In-browser `fetch()` fallback |
| `main.py` | 1,677 | Supervisor, signals, health watchdogs |
| `hd_scan.py` | 918 | Standalone product scanner |
| `utils.py` | 789 | DB access, tiers, subprocess helpers |
| `scan_scheduler.py` | 544 | Capacity-aware queue + dedupe |
| `hd_cookie_fetcher.py` | 529 | Akamai cookie acquisition |
| `find_stores.py` | 442 | Nearest stores for a ZIP |
| `browser_capacity.py` | 380 | RAM/CPU governor for browsers |
| `auto_deals.py` | 370 | Cross-store clearance leads |
| `local_proxy_forwarder.py` | 329 | Unauthenticated local shim in front of an authenticated proxy, because Chrome's `--proxy-server` cannot carry credentials |
| `check_proxies.py` | 313 | Grade a proxy pool against the live gateway |
| `result_cache.py` | 307 | Finished `/getdeals` results, expiring at the clearance drop rather than on a TTL |
| `homedepotdeal.py` | 275 | State slug and table mapping for the deals feed |
| `scan_limits.py` | 243 | Per-user rate limits on the commands that start a scan |
| `browser_identity.py` | 235 | UA / client hints / Chrome version |
| `tools_curate_autodeals.py` | 211 | Regenerates `nav_params.autodeals.txt` from a survey; not part of the running bot |
| `itemscan_cache.py` | 196 | Per-state item-scan cache |
| `logging_setup.py` | 180 | Rotation + archive pruning |
| `check_identity.py` | 162 | Find a browser identity the gateway accepts |
| `restart.py` | 156 | `/restart` helper |
| `hd_headers.py` | 148 | Gateway header construction |
| `transport_health.py` | 120 | Persisted API-vs-browser circuit breaker |
| `shutdown.py` | 108 | `/shutdown` helper |
| `proxy_utils.py` | 107 | Proxy pool parsing and formatting |
| `config.py` | 82 | Env config, `BASE_DIR`, `script_path()` |

---

## Known debt

Recorded honestly rather than hidden. None of this is blocking, all of it is
real.

**Oversized functions.** Thirty-four functions exceed 150 lines;
`bot.item_info` is 762 and `itemsearchworking.main` is 1,363. These are the
main obstacle to testing those paths. Splitting them needs integration coverage
that does not exist yet, so it has not been attempted blind. Note that
`itemsearchworking.main` builds its whole argument parser inline, so nothing can
test the CLI surface except by running `--help` in a subprocess, which is
exactly what `tests/test_cli_contract.py` does.

**Four copies of the `productClientOnlyProduct` query**, already drifted — 15 to
35 distinct leaf selections across `itemsearchworking`, `hd_scan`,
`hd_browser_api` and `products`. The practical effect is that **the browser
fallback returns less data than the direct path** (no `unitsClearancePrice`, no
`onlineStoreStatus`). Unifying them changes what every scan path requests and
needs live validation; `tests/test_query_drift.py` pins the current shape so it
cannot silently worsen in the meantime — for three of the four. Its `QUERY_RE`
expects the closing triple-quote on its own line, and `itemsearchworking.py`
closes with ` }"""`, so the copy on the `/iteminfo` path is matched by nothing
and can drift without failing a test. That is the copy most users hit.

**313 bare `except Exception:` handlers**, plus 123 more that bind the
exception and mostly do not re-raise. This is why the aislebay bug survived so
long: failures became data instead of errors. Worth narrowing incrementally,
starting with the ones that wrap network calls.

**Partial coverage of the scan orchestration.** 665 tests across 32 modules.
The parsers, web layer and CLI surface are covered. The scheduler is covered
under load (`tests/test_scheduler_load.py` runs a stand-in scanner with
stockcheck's argv shape and output naming), as are subprocess supervision,
proxy-pool resilience, transport selection and watchlist batching. Since then:
block-versus-empty detection, enrichment refusal, the check-stock pipeline,
component dispatch, both caches, scan rate limits and their wiring, auto-deals,
transport health, the pruned catalogue, redaction defaults, and repo integrity.

The scan *loops* inside `stockcheck` and `products` are still uncovered — they
need either a working proxy pool or a recorded-response harness, and neither
exists yet. Several of the tests that do exist are source analysis rather than
behaviour, because the thing worth guarding is coverage: it is easy to add a
command that scans and forget the limit, or a button whose click nothing routes,
and nothing at runtime would complain.

**External dependency risk.** The whole data layer depends on bot-management
systems that actively change. The six stale Chrome versions, the dead
`apionline` gateway and the inverted cookie guidance in the old README were all
fossils of previous breaks. Budget for this as ongoing maintenance, not a
one-time fix.
