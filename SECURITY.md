# Security Policy

## Reporting a vulnerability

Please report security issues **privately**, through GitHub's
[private vulnerability reporting](https://github.com/fruvs/hd-clearance-bot/security/advisories/new)
— the *Security* tab on this repository. Do not open a public issue for
anything that could be used against a running deployment before it is fixed.

Include enough to reproduce it: the affected file or endpoint, the request or
command, and what you got back. If you have a patch, a private advisory can
carry one.

There is no bounty, and no service-level agreement. This is a hobby project
maintained by one person.

## What is in scope

This repository is a bot you run yourself. There is no hosted service to
attack, so "in scope" means defects in *this code* that would compromise
someone who deploys it:

- Leaking a Discord bot token, OAuth client secret, Flask session key, proxy
  credentials, or TLS private key — through logs, error pages, debug output,
  the web dashboard, a Discord response, or a container layer.
- Authentication or authorisation flaws in the Flask dashboard: reaching an
  admin route without the admin role, or reading another user's data.
- Missing enforcement of the tier gating or scan rate limits in a way that lets
  one user exhaust another's quota or the host itself.
- Injection into a scanner subprocess through a value a Discord user controls
  (an item ID, a ZIP, a store ID).
- SQL injection or path traversal reachable from user input.

## What is not in scope

- Home Depot's own infrastructure. Please report anything you find there to
  Home Depot, not here.
- The fact that the bot scrapes an undocumented API, or that it can be
  configured with proxies. That is what the project is; see the disclaimer in
  the [README](README.md).
- Rate limits you can exceed by running your own instance against your own
  Discord server.
- Findings from a scanner with no demonstrated impact on this code.

## Operational notes for anyone running this

These are the sharp edges. None is a vulnerability in the code; all of them
have leaked a real secret for somebody.

- **Never commit `.env`, `proxies.txt`, `certs/`, or `watchlist.db`.** They are
  in `.gitignore` and `.dockerignore`, and CI fails if any of them becomes
  tracked or ends up inside the image — but the fastest way past all of that is
  `git add -f`.
- **`--debug` output is not safe to paste.** It dumps raw curl traces and full
  header sets, which carry Akamai session cookies and, if you use them, proxy
  credentials. `_redact_text_for_log` masks the known shapes and is covered by
  `tests/test_redaction.py`; read that file before pasting a trace into an
  issue.
- **Rotate a token the moment it is exposed** — in a screenshot, a log, a
  paste, or a commit. Regenerating it in the Discord Developer Portal takes
  seconds and invalidates the old one. Deleting the message does not.
- **`watchlist.db` holds Discord user IDs**, their ZIP codes and their watched
  items. It is personal data belonging to your users. Back it up somewhere
  private, and do not attach it to a bug report.
- **The dashboard trusts `ADMIN`.** Any Discord ID listed there can restart the
  bot, shut it down and read the admin panel. Keep it to accounts you control.
