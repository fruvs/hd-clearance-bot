---
name: Bug report
about: Something does not work
labels: bug
---

**What you ran**
The command or the button, and anything you passed to it.

**What you expected, and what happened**

**Logs**
The lines around the failure are worth more than a description.

> ⚠️ `--debug` output carries live session cookies and, if you use them, proxy
> credentials. Redaction is on by default; do not paste output produced with
> `--no-redact-secrets` or `DEBUG_LOG_SENSITIVE=1`. See
> [SECURITY.md](../../SECURITY.md).

**Environment**
- How you run it: Docker / systemd / `make run`
- Python version (`python -V`) — 3.12 is the supported runtime
- Are you using proxies?

**One thing worth ruling out first**
If everything started returning `206 GenericError` at once, run
`make check-identity` before anything else. A retired browser fingerprint looks
exactly like a dead proxy pool and is free to test.
