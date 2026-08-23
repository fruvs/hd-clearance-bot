**What this changes, and why**

**How you checked it**
`make check` is the bar. Say what else you ran — a real scan, a Discord click,
a container build.

- [ ] `make check` passes
- [ ] No secret, token, proxy list, database or personal identifier is added
- [ ] If a scanner CLI flag changed, `tests/test_cli_contract.py` is updated in
      this commit — those flags are an API with callers in `bot.py`
- [ ] If a Home Depot response shape changed, the fixture in `tests/fixtures/`
      is re-captured rather than the assertion loosened

**Anything a reviewer should look at twice**
