# config.py
import os
from dotenv import load_dotenv

load_dotenv()

# Discord & Flask
USER_TOKEN            = os.getenv("USER_TOKEN")
TOKEN                 = os.getenv("TOKEN")
PORT                  = os.getenv("PORT")
BASE_URL              = os.getenv("BASE_URL")
DISCORD_CLIENT_ID     = os.getenv("DISCORD_CLIENT_ID")
DISCORD_CLIENT_SECRET = os.getenv("DISCORD_CLIENT_SECRET")
DISCORD_REDIRECT_URI  = os.getenv("DISCORD_REDIRECT_URI")
DISCORD_API_BASE      = "https://discord.com/api"

# Admin & roles
ADMIN                 = os.getenv("ADMIN", "")
BASEACCESSROLEID      = os.getenv("BASEACCESSROLEID", "")
STATEACCESSROLEID     = os.getenv("STATEACCESSROLEID", "")
NATIONALACCESSROLEID  = os.getenv("NATIONALACCESSROLEID", "")

# Rate-limits & cooldowns
Basic_GETDEALS_WEEKLY_LIMIT           = int(os.getenv("Basic_GETDEALS_WEEKLY_LIMIT", "10"))
state_GETDEALS_WEEKLY_LIMIT           = int(os.getenv("state_GETDEALS_WEEKLY_LIMIT", "10"))
National_GETDEALS_WEEKLY_LIMIT        = int(os.getenv("National_GETDEALS_WEEKLY_LIMIT", "10"))
Basic_ITEMINFO_COOLDOWN               = int(os.getenv("Basic_ITEMINFO_COOLDOWN", "10"))
Basic_ITEMINFO_STATE_DAILY_LIMIT      = int(os.getenv("Basic_ITEMINFO_STATE_DAILY_LIMIT", "1"))
Basic_ITEMINFO_SCANALL_DAILY_LIMIT    = int(os.getenv("Basic_ITEMINFO_SCANALL_DAILY_LIMIT", "1"))
state_ITEMINFO_COOLDOWN               = int(os.getenv("state_ITEMINFO_COOLDOWN", "10"))
state_ITEMINFO_STATE_WEEKLY_LIMIT     = int(os.getenv("state_ITEMINFO_STATE_WEEKLY_LIMIT", "-1"))
state_ITEMINFO_SCANALL_WEEKLY_LIMIT   = int(os.getenv("state_ITEMINFO_SCANALL_WEEKLY_LIMIT", "-1"))
National_ITEMINFO_COOLDOWN            = int(os.getenv("National_ITEMINFO_COOLDOWN", "10"))
National_ITEMINFO_STATE_WEEKLY_LIMIT  = int(os.getenv("National_ITEMINFO_STATE_WEEKLY_LIMIT", "-1"))
National_ITEMINFO_SCANALL_WEEKLY_LIMIT= int(os.getenv("National_ITEMINFO_SCANALL_WEEKLY_LIMIT", "-1"))

# Single source of truth for settings that more than one process reads.
#
# These previously had different defaults in bot.py and flask_app.py. Because
# flask_app seeds the admin_settings table and bot.py only falls back to its own
# default when that row is absent, the effective behaviour depended on which
# process touched the database first -- an ordering nobody controls.

# `/iteminfo --scan-all` touches every store in stores_by_state.json (2,011 of
# them). bot.py defaulted this ON while flask_app seeded it OFF. Off is the
# safe reading and matches what the tier quotas assume, so that is the default;
# it stays runtime-toggleable from the admin panel.
SCANALL_ENABLED_DEFAULT = os.getenv("SCANALL_ENABLED", "0").strip().lower() in ("1", "true", "yes", "on")

# Browser count for heavy /iteminfo work. bot.py had two different defaults for
# this same variable (20 at one call site, 12 at another) and .env.example
# documented 20. The capacity governor caps the real number anyway; this is only
# the request.
ITEMINFO_HEAVY_DESIRED_BROWSERS = int(os.getenv("ITEMINFO_HEAVY_DESIRED_BROWSERS", "20"))

BOT_VERSION = os.getenv("BOT_VERSION", "0.1.0")
# Absolute, always. os.path.dirname(__file__) yields "" when a module is loaded
# from the current directory, which silently turns every path built from it into
# a CWD-relative one -- and the scanners are launched as subprocesses by path.
BASE_DIR    = os.path.dirname(os.path.abspath(__file__))
ITEMSEARCH_PY = os.path.join(BASE_DIR, "itemsearchworking.py")


def script_path(name: str) -> str:
    """
    Absolute path to a sibling script.

    The bot runs the scanners as subprocesses by filename. Passing a bare
    relative name works only while the process CWD happens to be the repo root,
    so anything that changes the working directory (a systemd unit with a
    different WorkingDirectory, a chdir in a helper) breaks the Discord commands
    at runtime with no import error to warn you.
    """
    return name if os.path.isabs(name) else os.path.join(BASE_DIR, name)

# Storage & templates
TEMPLATES_DIR = os.path.join(BASE_DIR, "templates")
OUTPUT_DIR    = os.path.join(BASE_DIR, "output_files")

# Sanity check
if not TOKEN or not PORT or not BASE_URL:
    raise ValueError("TOKEN, PORT, and BASE_URL must be set in the environment.")