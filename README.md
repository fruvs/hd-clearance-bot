# Why

I made this project because I got tired of paying outrageous prices for servers
that offer deals and then sell Home Depot as a separate subscription.
I made my own bot using the same info sources that they use, but for free. It
might not have all of the same features as the paid platforms, but in my opinion
it's better than paying $120+ per month.
If you have questions about the bot or how to set it up, feel free to contact me.

# Home Depot Clearance Discord Bot

[![CI](https://github.com/fruvs/hd-clearance-bot/actions/workflows/ci.yml/badge.svg)](https://github.com/fruvs/hd-clearance-bot/actions/workflows/ci.yml)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](.python-version)

A Discord bot (plus a Flask web dashboard) for finding Home Depot clearance and
penny deals. It looks up item pricing and stock across stores, scans whole
stores or states for clearance deals, watches items for price drops, and posts
deals to Discord — all driven by Home Depot's public GraphQL endpoints with an
optional headless-browser fallback for bot-detection bypass.

> **Disclaimer.** This project is provided for educational and personal use. It
> interacts with Home Depot's website/API and may be subject to their Terms of
> Service. You are responsible for how you use it, including any proxies and the
> request volume you generate. No affiliation with or endorsement by The Home
> Depot is implied.

---

## Features

- **`/iteminfo`** — look up a single item's price/stock for one store, an entire
  state, or every store nationwide.
- **`/getdeals`** — scan a single store's clearance-bearing categories for
  clearance and penny signals, then enrich them into rich Discord cards. The
  default sweep is the pruned 757-param list in `nav_params.pruned.txt`; set
  `NAVPARAMS_PATH` to `nav_params.txt` to cover all 8,615.
- **Watchlists** — `/watch`, `/mywatchlist`, `/removewatch`, `/clearwatch`;
  background monitoring notifies on price drops and restocks.
- **Store + stock tools** — `/findstores`, `/checkstock`.
- **Auto-deals** (off unless `AUTO_DEALS_ENABLED=1`) — sweeps a curated
  category list across stores and posts *cross-store leads*: the same item
  marked down to the same percentage at `AUTO_DEALS_MIN_STORES` separated stores
  (default 3), routed to threshold-based channels (50/60/70/80/90% off). One
  store's clearance is mostly local noise; agreement across stores is what a
  corporate markdown looks like.
- **Web dashboard** — Flask app with Discord OAuth login, an admin panel, and a
  browsable item-search UI.
- **Tiered access & rate limits** — role-gated `basic` / `state` / `national`
  tiers with per-tier cooldowns and quotas, plus a per-user limit on the
  commands that start a scan: `/checkstock` and its DM button are one every 10s,
  20/hour, 80/day; `/watch` and its button one every 15s, 15/hour, 50/day.
  Admins and the `unlimited` tier are exempt, and all six numbers are
  overridable as `SCAN_LIMIT_*`.

---

## Architecture

```
Discord  ──► bot.py ──► scan_scheduler.py ──► subprocess scanners
   ▲           │         (capacity-aware)      │
   │           │                               ├─ stockcheck.py        (catalogue scan → signals)
   │           │                               ├─ products.py          (enrich signals → cards)
   │           │                               └─ itemsearchworking.py (single item across stores)
   │           │
   │           ├─ find_stores.py  (nearest stores by ZIP — spawned directly,
   │           │                   outside the capacity gate)
   │           ├─ hd_browser_api.py / hd_cookie_fetcher.py  (browser fallback)
   │           └─ watchlist.db (SQLite)
   │
Flask (flask_app.py) ──► web dashboard, OAuth, admin panel
```

**Two main flows:**

- **`/getdeals`** → `stockcheck.py` scans the store's pruned category nav-params and
  writes a `.signals.jsonl` of `{itemId, type}` rows → `products.py` enriches
  each into a card (brand, name, original/clearance price, % off, stock,
  aisle/bay) → results posted to Discord.
- **`/iteminfo`** → `itemsearchworking.py` runs Home Depot GraphQL API-first for
  the item across the requested store(s)/state, writing JSONL results plus a
  summary; `find_stores.py` resolves nearby stores from a ZIP.

`scan_scheduler.py` + `browser_capacity.py` throttle concurrent scans against
available CPU/RAM and an interactive/background priority queue.

For how the pieces fit together — the subprocess model, the transport layer,
and which refactors are unsafe — see **[ARCHITECTURE.md](ARCHITECTURE.md)**.

For a full breakdown of every external API the bot calls — Home Depot's GraphQL
operations, store search, Discord, and the third-party feeds — including request
shapes, response data, and failure modes, see **[API_REFERENCE.md](API_REFERENCE.md)**.

---

## Requirements

- **Python 3.12** — this is a pin, not a floor. Three runtime dependencies are
  version-sensitive, and the constraint is recorded in `.python-version`:
  - `undetected-chromedriver` imports `distutils`, removed from the stdlib in
    3.12 (PEP 632), so `setuptools` is an explicit runtime dependency
  - `nodriver` >= 0.48 ships a non-UTF-8 byte in `cdp/network.py` and raises
    `SyntaxError` on import under 3.13+; pinned to 0.47
  - `uvloop` 0.21 does not import on 3.14 (it uses an asyncio internal that was
    removed); it is optional acceleration and carries an environment marker
- **Google Chrome / Chromium** — needed in practice, not just in theory. The
  browser fallback is on by default (`ITEMINFO_BROWSER_FALLBACK=1`) and
  `/getdeals` retries in browser mode automatically when the API path is
  refused, which it often is.
- **A display, on a headless Linux host.** Chrome runs *headed* on purpose:
  headless announces itself in the User-Agent and Akamai reads that signal. The
  container installs Xvfb and starts it for you; a bare-metal systemd
  deployment has to supply `DISPLAY` itself.
- `curl` on `PATH` — **optional**. The default transport is `curl_cffi`
  in-process; the `curl` subprocess is used only by `--debug` tracing,
  `HD_HTTP_TRANSPORT=curl`, and the container healthcheck.
- Optionally `playwright` and `playwright-stealth`, for the Playwright branch of
  the cookie fetcher (`hd_cookie_fetcher.py`, `stockcheck.py`). They are not in
  `requirements.txt`; both call sites probe for them and skip that branch when
  they are absent, so a plain install is a supported configuration.
- HTTP proxies are **optional**, and commodity ones do not work here — see the
  measurements under Setup. Running direct-only is supported.

---

## Setup

1. **Install dependencies:**
   ```bash
   make install          # creates .venv on python3.12 and installs pinned deps
   ```
   Or by hand:
   ```bash
   python3.12 -m venv .venv && source .venv/bin/activate
   pip install -r requirements.txt
   ```

2. **Configure environment:**
   ```bash
   cp .env.example .env
   # then edit .env — at minimum set TOKEN, PORT, BASE_URL and FLASK_SECRET_KEY
   ```
   `FLASK_SECRET_KEY` is not optional: `flask_app.py` exits immediately without
   it. Generate one with
   `python -c "import secrets;print(secrets.token_hex(32))"`. If you want the
   dashboard's Discord login, also set `DISCORD_CLIENT_ID`,
   `DISCORD_CLIENT_SECRET` and `DISCORD_REDIRECT_URI`.
   Create your bot at the [Discord Developer Portal](https://discord.com/developers/applications),
   enable the required intents, and put the token in `TOKEN`. Add your own Discord
   user ID to `ADMIN` to unlock admin commands.

3. **Add proxies (optional — and check them):**
   ```bash
   cp proxies.txt.example proxies.txt
   # one proxy per line: host:port  |  host:port:user:pass  |  scheme://user:pass@host:port

   make check-proxies    # grade the pool against the live gateway
   ```
   **Check before you trust them, and check your identity first.** A sudden
   `206 GenericError` on everything is usually a retired browser fingerprint,
   not a dead proxy — run `make check-identity` before spending money. Commodity
   proxies mostly do not work here regardless: measured with a known-good
   identity, a 10-proxy Webshare datacenter pool scored 0/10, and a 20,000-session
   Webshare *residential* pool scored ~0.3%, while direct scored 5/5.

   Note also that the host's own IP is consumable: three hours of testing was
   enough to exhaust one, after which no browser identity worked. A single
   `/getdeals` is ~9,500 requests. `check_proxies.py` always probes DIRECT
   alongside the pool, which is what distinguishes "these proxies are blocked"
   from "our browser identity is wrong" — the two causes of a 206 need opposite
   fixes. Use `--prune-to proxies.txt` to keep only the usable routes.

   Running with no proxies at all is a supported configuration; every scan path
   degrades to direct on its own.

4. **Check the host is ready, then run:**
   ```bash
   make preflight        # reports python version, .env, proxies, db, curl
   make run              # or: python3 main.py
   ```
   `main.py` is the supervisor/entry point. `restart.py` and `shutdown.py` are
   helper scripts (used by the `/restart` and `/shutdown` admin commands).

Reference data files ship with the repo so the bot works out of the box:
`stores_by_state.json` (US store list) and `uszips.csv`, which is the free
[SimpleMaps US Zip Codes database](https://simplemaps.com/data/us-zips) —
33,786 rows, used under CC BY 4.0.

---

## Slash commands

| Command | Description |
| --- | --- |
| `/start` | **Run this first.** Sets your default ZIP and nearby-store list; the other commands are gated on it |
| `/iteminfo` | Item price/stock for a store, a state, or nationwide |
| `/getdeals` | Scan a store's catalog for clearance & penny deals |
| `/watch` | Add an item to your watchlist (price-drop monitoring) |
| `/mywatchlist` | *Deprecated* — replies with a link to the dashboard, which is where the watchlist lives now |
| `/removewatch` | Remove one item from your watchlist |
| `/clearwatch` | Clear your whole watchlist |
| `/findstores` | Find the 8 closest stores to a ZIP |
| `/checkstock` | Check an item's stock across nearby stores |
| `/limits` | Show your remaining usage limits |
| `/help` | Detailed help for all commands |
| `/about` | Bot/developer info |
| `/post`, `/trigger_scan`, `/restart`, `/shutdown` | Admin-only (gated by `ADMIN`) |

---

## Item search transport

`/iteminfo`, `/getdeals`, web iteminfo, admin `/post`, and watchlist monitoring
run Home Depot GraphQL **API-first** by default. If the direct API pass leaves
unresolved store/ZIP pairs, `ITEMINFO_BROWSER_FALLBACK=1` runs a headless-browser
fallback **only** for those failed pairs.

Force the legacy browser-first behaviour for debugging by setting any of
`ITEMINFO_FORCE_BROWSER`, `ITEMINFO_WEB_FORCE_BROWSER`, `POST_FORCE_BROWSER`,
`WATCHLIST_FORCE_BROWSER`, or `GETDEALS_FORCE_BROWSER` to `1`.

Direct API requests do **not** auto-fetch browser cookies by default. Set
`HD_COOKIE` explicitly, pass `--refresh-cookies`, or set `HD_AUTO_COOKIE=1` to
enable them.

> **Measured note (2026-08).** Earlier guidance here said cookies *cause* the
> `206 GenericError` and that running cookieless was safer. Neither the advice
> nor the diagnosis was right. The 206 was a **fingerprint mismatch**.
>
> `curl_cffi` presents a specific Chrome TLS fingerprint (0.15.0 impersonates
> `chrome146`). If the `User-Agent` and `sec-ch-ua` headers declare a different
> version, the request is self-inconsistent and the gateway returns 206.
> Measured cookieless, from one residential IP, no proxy:
>
> | Declared UA / `sec-ch-ua` | Result |
> | --- | --- |
> | 146 / 146 — matches the TLS fingerprint | **200 OK** (3/3) |
> | 144 / 144 | 206 GenericError (3/3) |
> | 120 / 120 | 206 GenericError (3/3) |
> | 146 / 131 — UA and hint disagree | 206 GenericError (3/3) |
>
> Confirmed on `productClientOnlyProduct`, `searchModel` and
> `mediaPriceInventory`, across two stores. The codebase previously had six
> different Chrome versions hardcoded, so most paths were guaranteed to
> mismatch. They now come from `browser_identity.py`. The test guarding this
> deliberately does *not* require `CHROME_MAJOR` to equal `curl_cffi`'s
> `DEFAULT_CHROME` — the newest profile is the first the gateway retires, so
> pinning to it would force the broken configuration. It fails only when
> `CHROME_MAJOR` names a profile `curl_cffi` no longer ships.
>
> Consequences: **cookies are not required for this API path** — stripping the
> Akamai set, the PerimeterX set, or all 35 cookies changed nothing once the
> version matched. And plain `curl` still gets a blanket 403 regardless, because
> its TLS fingerprint is not Chrome's at all.

### Proxy pool tuning

A 206 route is put on cooldown first and only *quarantined* after N consecutive
hits. Quarantine expires (`PROXY_REVIVE_SECS`, backing off per offence), so a
bad patch no longer retires a route for the rest of the run — which used to end
with `RuntimeError("No available routes")` mid-scan on a low-quality pool.
DIRECT is never quarantined.

- `GETDEALS_STOCKCHECK_206_DISABLE_THRESHOLD` — consecutive 206s before a route
  is quarantined. Defaulted to `1`, now `6`, matching `stockcheck.py`'s own
  default and its documented "cooldown first" design. **Raise it, don't lower
  it.**
- `GETDEALS_STOCKCHECK_206_COOLDOWN` — seconds a route sits out after a 206.
  Was `30`, now `240`, again matching the scanner's own default.
- `GETDEALS_STOCKCHECK_SKIP_PROXY_VALIDATE` — now defaults to `0` (validate).
  One tiny probe per proxy, run in parallel, and it is the single most effective
  setting on a weak pool. Skipping it does not avoid the cost; it pays it one
  real request at a time, mid-scan, with a cooldown attached to each discovery.
- `PROXY_ONLY_STRICT` — `/getdeals` passes `--proxy-only`. When validation
  leaves no healthy proxies it now enables DIRECT and warns, instead of
  aborting; aborting shows the user "No Clearance Items Found" *and* charges a
  weekly quota slot. Set to `1` where the host IP must never be used.
- `GETDEALS_STOCKCHECK_CONCURRENCY`, `GETDEALS_STOCKCHECK_PER_PROXY_RPS`,
  `GETDEALS_STOCKCHECK_MAX_PROXIES`, `GETDEALS_STOCKCHECK_TIMEOUT_SECS` — tune
  for pool size/quality and how large a store's catalog is.

A heavy `/getdeals` scan can temporarily saturate a shared pool and slow
concurrent `/iteminfo` requests until it recovers.

---

## Development

```bash
make install-dev     # runtime + pytest/ruff
make test            # run the suite
make lint            # ruff, narrow rule set — real defects, not style
make check           # lint + tests + the tracked-secrets assert
```

665 tests across 32 modules, none of which need network access, Chrome or
proxies. CI runs the same suite on 3.12, and again on 3.13 where it is allowed
to fail, plus a byte-compile, a runtime-import probe, `gitleaks` over the full
history, and a container build that asserts no secret-bearing file reaches an
image layer.

The parser tests run against real GraphQL responses captured in
`tests/fixtures/`. Those four files are the schema contract: if Home Depot
changes a response shape, the parsers fail loudly here instead of the scanner
quietly writing empty records. `tests/test_repo_integrity.py` additionally
asserts that nothing imports a module the repo does not ship, that no
secret-bearing file is tracked, and that `.dockerignore` stays a superset of
`.gitignore`.

Contributions are welcome — see **[CONTRIBUTING.md](CONTRIBUTING.md)**, which
lists the four constraints that no test catches at import time.

When Home Depot changes a response shape, re-capture the affected fixture
rather than loosening the assertion.

## Deployment

**Docker** (recommended — pins the Python version and ships Chromium):

```bash
cp .env.example .env      # fill it in first
make docker-up            # preps the bind-mount paths, then compose up -d --build
```

Use `make docker-up` rather than `docker compose up` directly, at least the
first time. The compose file bind-mounts `watchlist.db`, `proxies.txt` and
`certs/`, and Docker creates a missing bind-mount source as a **root-owned
directory** — so on a fresh clone a bare `docker compose up` silently turns your
database into a directory you cannot open or delete without `sudo`. The
`docker-prep` target just touches the files first.

Those paths are mounted rather than baked in, and `.dockerignore` keeps them —
along with the proxy-state files, every runtime cache, and any `.env.<suffix>`
— out of the build context entirely. `shm_size` is raised to 1 GB because
Chrome's 64 MB default kills tabs under load.

**systemd** (bare metal): see `deploy/hd-clearance-bot.service`. It allows a
90-second SIGTERM grace so in-flight scans finish and the database closes
cleanly, and raises `LimitNOFILE` because the scanner opens a lot of sockets.

### Operations

- **Logs are bounded.** `bot.log` rotates at 50 MB × 5 backups; the per-event
  archive in `logs/` is pruned by age and count. Tune with `LOG_MAX_BYTES`,
  `LOG_BACKUP_COUNT`, `LOG_ARCHIVE_MAX_FILES`, `LOG_ARCHIVE_MAX_AGE_DAYS`.
  These defaults exist because an earlier unrotated deployment reached a
  879 MB log file and 6,773 archive entries.
- **Health endpoints:** `/health`, `/ping`, `/ready`. Docker and any external
  monitor should use `/ready`, not a bare port probe.
- **Aisle/bay results carry a status.** Records now include
  `AisleBay.Status` of `ok`, `none` (the item genuinely has no aisle at that
  store) or `unavailable` (the lookup never returned an answer). Treat
  `unavailable` as missing data, not as an absence.
- **Browser identity is centralised** in `browser_identity.py`. The User-Agent,
  the `sec-ch-ua` client hints, and the TLS fingerprint `curl_cffi` presents
  must all claim the same Chrome version. Bumping `curl_cffi` does not
  automatically require a `CHROME_MAJOR` change; the knob stays turnable on
  purpose. When everything starts returning 206 at once, sweep the identity with
  `make check-identity` before suspecting the proxies.

## Security & secrets

The provided `.gitignore` excludes `.env`, `certs/`, proxy lists,
databases, logs, and generated scan output. **Never commit your `.env`,
`proxies.txt`, certificates, or `watchlist.db`.**

This is a public repo handling Discord tokens, TLS private keys and credentialed
proxies, so that is enforced rather than trusted: CI runs gitleaks over full
history, asserts no secret-bearing path is tracked, and checks that none ends up
inside the container image. `make secrets-check` runs the same check locally.

Debug output (`--debug`) dumps raw curl traces and headers, which carry Akamai
session cookies and proxy credentials. Redaction is **on by default** —
`--redact-secrets` and `DEBUG_LOG_SENSITIVE=0` — and both defaults are pinned by
tests, because for a while they were not: the flag existed, nothing passed it,
and the masking code was unreachable. Output produced with
`--no-redact-secrets` or `DEBUG_LOG_SENSITIVE=1` is not safe to paste anywhere.

For how to report a vulnerability, and the operational notes that go with
running this, see **[SECURITY.md](SECURITY.md)**.

---

## Credits

Created and maintained by **[fruvs](https://github.com/fruvs)**.

## License

Copyright (C) 2026 fruvs.

Released under the **GNU General Public License v3.0**. See [LICENSE](LICENSE).

`uszips.csv` is the SimpleMaps US Zip Codes database, used under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
