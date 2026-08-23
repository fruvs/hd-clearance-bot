# Contributing

Pull requests are welcome. This file is short on process and long on the things
that will actually break if you do not know them.

## Getting set up

```bash
make install-dev      # .venv on python3.12, runtime + pytest + ruff
cp .env.example .env  # TOKEN, PORT and BASE_URL must be set or nothing imports
make check            # ruff, the test suite, and the tracked-secrets check
```

**Python 3.12 is a pin, not a floor.** Three runtime dependencies are
version-sensitive and the reasons are written next to them in
`requirements.txt`: `undetected-chromedriver` needs `distutils` (gone in 3.12,
hence the explicit `setuptools`), `nodriver` >= 0.48 does not import on 3.13+,
and `uvloop` 0.21 does not import on 3.14. CI also runs 3.13 so we hear about
breakage early, and that job is allowed to fail.

You do not need Chrome, proxies, or network access to run the tests.

## Before you open a PR

`make check` must pass. CI runs the same thing plus a `gitleaks` scan over the
full history and a build that proves no secret-bearing file reaches a container
layer.

Keep pins pinned. Every exact version in `requirements.txt` that carries a
comment is load-bearing, and the comment says what broke. Dependabot is
configured for GitHub Actions only, deliberately — an automated bump of
`aiohttp` or `nodriver` here does not fail loudly, it makes every slash command
answer "Something went wrong".

## Things that will bite you

These are the constraints that no test catches at import time.
[ARCHITECTURE.md](ARCHITECTURE.md) has the full list with the reasoning; this is
the short version.

1. **The scanners are launched by filename.** `bot.py` spawns
   `stockcheck.py`, `products.py`, `itemsearchworking.py` and `find_stores.py`
   as subprocesses from paths built on `config.BASE_DIR`. Moving them into a
   package breaks every launch *at runtime*, when someone runs a command — no
   import check will catch it. Always resolve paths through
   `config.script_path()`.

2. **Their CLI flags are an API.** Renaming `--store-id` is a breaking change
   with callers you must update in the same commit.
   `tests/test_cli_contract.py` pins every flag that is actually passed.

3. **Flask endpoint names are referenced from templates.** Renaming a view
   function changes its endpoint and breaks rendering at request time. Pin
   `endpoint=` when you rename.

4. **`config.py` raises at import** when `TOKEN`, `PORT` or `BASE_URL` are
   unset, and nearly everything imports it. `tests/conftest.py` sets
   placeholders.

5. **`browser_identity.CHROME_MAJOR` is the highest-consequence constant here.**
   The declared User-Agent, the `sec-ch-ua` hints and the TLS fingerprint
   `curl_cffi` presents must all claim the same Chrome version, or the gateway
   returns `206 GenericError` on everything. If you bump `curl_cffi`, update
   `CHROME_MAJOR` — a test fails when they disagree.

## Tests

The fixtures in `tests/fixtures/` are real captured gateway responses, and they
are the schema contract. When Home Depot changes a response shape, **re-capture
the fixture** — do not loosen the assertion. Loosening it is how a parser
starts silently writing empty records.

Tests marked `live` hit the real Home Depot API and are deselected by default.

If you are fixing a bug, add the test that fails first. Several tests in this
repo exist because a fix looked right and was not; they are named after the
symptom rather than the function, on purpose.

## Style

`ruff.toml` selects a deliberately narrow rule set — real defects, not
formatting. There is no auto-formatter; match the file you are editing.

Comments here explain **why**, not what. A comment that restates the code is
noise; a comment recording the measurement behind a constant, or the failure
that produced a guard, is the most valuable thing in the file. Most of the
existing ones are the second kind — please keep that up.

Commit messages say what the commit changes for a user or an operator, in the
imperative, on one line. Look at `git log --oneline` for the register.

## Reporting bugs

Open an issue with what you ran, what you expected and what happened. If it
involves a scan, the run's log lines are worth more than a description — but
**read [SECURITY.md](SECURITY.md) before pasting `--debug` output**, which
carries session cookies and proxy credentials.

Security issues do not go in the issue tracker. See
[SECURITY.md](SECURITY.md).
