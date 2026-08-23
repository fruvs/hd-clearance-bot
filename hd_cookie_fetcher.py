#!/usr/bin/env python3
"""
Automatic cookie fetcher for Home Depot API requests.

Uses Selenium with Chrome to visit homedepot.com and collect the Akamai
bot management cookies (bm_*, _abck, ak_bmsc) needed for API requests.

Cookies are cached to a local file and reused until they expire.
"""

import json
import os
import sys
import time
from pathlib import Path
from typing import Optional, Dict, Tuple
import browser_identity

# Cookie cache settings
COOKIE_CACHE_DIR = Path.home() / ".cache" / "hd_cookies"
COOKIE_CACHE_FILE = COOKIE_CACHE_DIR / "cookies.json"
COOKIE_MAX_AGE_SECONDS = 3600  # 1 hour - Akamai cookies typically last longer but refresh often

# Product page used to trigger full Akamai cookie setup.  Any active product works.
# Override via HD_COOKIE_TRIGGER_URL if this product is ever removed.
_COOKIE_TRIGGER_URL = os.getenv(
    "HD_COOKIE_TRIGGER_URL",
    "https://www.homedepot.com/p/DEWALT-20V-MAX-Cordless-5-Tool-Combo-Kit-2-4-0Ah-Batteries-and-Charger-DCK560D1M1/317955512",
)


def abck_is_validated(cookies_dict: dict) -> bool:
    """
    Has Akamai's sensor actually validated this ``_abck``?

    The cookie is set on the first page load, but it starts in an *unvalidated*
    state and only becomes trustworthy once the sensor's POST completes. The
    second `~`-separated field carries that: ``~-1~`` means not yet validated,
    ``~0~`` means validated.

    Presence alone is therefore not evidence of anything. Measured: a fetch that
    reported "Got 41 cookies including ['bm_sz', '_abck']" carried ``~-1~``, and
    replaying it against the API changed nothing at all -- 0/6 either way. The
    fetcher was announcing success for a cookie that was inert.
    """
    raw = cookies_dict.get("_abck")
    if not raw:
        return False
    parts = str(raw).split("~")
    return len(parts) > 1 and parts[1] not in ("-1", "")


def _uc_support_dir() -> Path:
    return Path.home() / "Library" / "Application Support" / "undetected_chromedriver"


def _uc_cached_driver_path() -> Path:
    return _uc_support_dir() / "undetected_chromedriver"


def _uc_driver_version_from_error(message: str) -> Optional[int]:
    import re

    match = re.search(r"only supports chrome version\s+(\d+)", message or "", flags=re.IGNORECASE)
    if not match:
        return None
    try:
        return int(match.group(1))
    except Exception:
        return None


def _is_uc_driver_version_mismatch_error(exc: Exception) -> bool:
    message = str(exc or "")
    return (
        "session not created" in message.lower()
        and _uc_driver_version_from_error(message) is not None
    )


def _purge_uc_cached_driver() -> bool:
    cached_driver = _uc_cached_driver_path()
    try:
        if cached_driver.exists():
            cached_driver.unlink()
            print(f"[cookie-fetch] Removed stale undetected-chromedriver cache: {cached_driver}", file=sys.stderr)
            return True
    except Exception as exc:
        print(f"[cookie-fetch] Failed to remove stale undetected-chromedriver cache: {exc}", file=sys.stderr)
    return False


def _ensure_cache_dir():
    """Create cookie cache directory if it doesn't exist."""
    COOKIE_CACHE_DIR.mkdir(parents=True, exist_ok=True)


def _load_cached_cookies() -> Optional[Dict]:
    """Load cookies from cache file if they exist and are fresh."""
    if not COOKIE_CACHE_FILE.exists():
        return None

    try:
        with open(COOKIE_CACHE_FILE, "r") as f:
            data = json.load(f)

        # Check if cookies are still fresh
        cached_at = data.get("cached_at", 0)
        if time.time() - cached_at > COOKIE_MAX_AGE_SECONDS:
            return None

        return data
    except Exception:
        return None


def _save_cookies_to_cache(cookie_string: str, cookies_dict: Dict):
    """Save cookies to cache file."""
    _ensure_cache_dir()
    data = {
        "cached_at": time.time(),
        "cookie_string": cookie_string,
        "cookies": cookies_dict,
    }
    with open(COOKIE_CACHE_FILE, "w") as f:
        json.dump(data, f)


def _check_selenium_available() -> bool:
    """Check if Selenium and Chrome WebDriver are available."""
    try:
        from selenium import webdriver  # noqa: F401  -- availability probe, not a use
        from selenium.webdriver.chrome.options import Options  # noqa: F401  -- availability probe, not a use
        return True
    except ImportError:
        return False


def _fetch_cookies_with_selenium(headless: bool = True, timeout: int = 30, test_api: bool = True) -> Tuple[str, Dict]:
    """
    Use Selenium with Chrome to fetch fresh cookies from homedepot.com.

    If test_api is True, will also make a test API request from within the browser
    to ensure cookies are valid for API access.

    Returns (cookie_string, cookies_dict) where cookie_string is ready to use
    in HTTP headers and cookies_dict is the raw cookie data.
    """
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options

    options = Options()
    if headless:
        options.add_argument("--headless=new")

    # Standard Chrome options for better compatibility
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    options.add_argument("--window-size=1920,1080")
    # Only override the User-Agent when we can make it match the binary that is
    # actually running. A launched Chrome produces its own TLS handshake, so
    # claiming a different version here recreates the exact mismatch that made
    # the API return 206. No override is the safe default: an untouched browser
    # is self-consistent by construction.
    _local_ua = browser_identity.local_chrome_user_agent()
    if _local_ua:
        options.add_argument(f"--user-agent={_local_ua}")

    # Disable automation flags that might trigger bot detection
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option("useAutomationExtension", False)
    options.add_argument("--disable-blink-features=AutomationControlled")

    driver = None
    try:
        driver = webdriver.Chrome(options=options)

        # Set a longer page load timeout
        driver.set_page_load_timeout(timeout)

        # Visit the home page first to get initial cookies
        print("[cookie-fetch] Visiting homedepot.com...", file=sys.stderr)
        driver.get("https://www.homedepot.com")

        # Wait for page to fully load and Akamai JS to execute
        time.sleep(3)

        # Navigate to a real product page to trigger GraphQL requests
        print("[cookie-fetch] Loading product page to trigger API cookies...", file=sys.stderr)
        try:
            # Use a real product URL that will trigger GraphQL calls
            driver.get(_COOKIE_TRIGGER_URL)
            # Wait for the page and API calls to complete
            time.sleep(5)
        except Exception as e:
            print(f"[cookie-fetch] Product page load error (continuing): {e}", file=sys.stderr)

        # Collect all cookies
        selenium_cookies = driver.get_cookies()

        # Convert to cookie string format
        cookies_dict = {}
        for c in selenium_cookies:
            cookies_dict[c["name"]] = c["value"]

        cookie_parts = [f"{c['name']}={c['value']}" for c in selenium_cookies]
        cookie_string = "; ".join(cookie_parts)

        # Verify we got the important Akamai cookies
        important_cookies = ["bm_sz", "bm_sv", "_abck", "ak_bmsc"]
        found_important = [c for c in important_cookies if c in cookies_dict]

        if not found_important:
            print(f"[cookie-fetch] Warning: Missing Akamai cookies. Got: {list(cookies_dict.keys())}", file=sys.stderr)
        elif not abck_is_validated(cookies_dict):
            # Having _abck is not the same as having a *useful* _abck.
            print(
                f"[cookie-fetch] Warning: got {len(selenium_cookies)} cookies "
                f"({found_important}) but _abck is still unvalidated (~-1~). Akamai's "
                "sensor did not complete, so these cookies will not authorise API "
                "requests. Use browser mode instead of exporting cookies.",
                file=sys.stderr,
            )
        else:
            print(
                f"[cookie-fetch] Got {len(selenium_cookies)} cookies including "
                f"{found_important}; _abck validated",
                file=sys.stderr,
            )

        return cookie_string, cookies_dict

    finally:
        if driver:
            driver.quit()


def _fetch_cookies_with_playwright(headless: bool = True, timeout: int = 30) -> Tuple[str, Dict]:
    """
    Use Playwright with Chromium to fetch fresh cookies from homedepot.com.
    Fallback if Selenium is not available.
    """
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=headless)
        # Match the launched browser, or leave its own UA alone. Declaring a
        # version the binary is not recreates the UA-vs-TLS mismatch that made
        # the API return 206.
        _ctx_kwargs = {"viewport": {"width": 1920, "height": 1080}}
        _local_ua = browser_identity.local_chrome_user_agent()
        if _local_ua:
            _ctx_kwargs["user_agent"] = _local_ua
        context = browser.new_context(
            **_ctx_kwargs,
        )
        page = context.new_page()

        try:
            print("[cookie-fetch] Visiting homedepot.com...", file=sys.stderr)
            page.goto("https://www.homedepot.com", timeout=timeout * 1000)
            page.wait_for_load_state("networkidle", timeout=timeout * 1000)

            # Navigate to product page
            print("[cookie-fetch] Loading product page to complete cookie setup...", file=sys.stderr)
            try:
                page.goto("https://www.homedepot.com/p/1", timeout=10000)
                page.wait_for_timeout(2000)
            except Exception:
                pass

            # Get cookies
            playwright_cookies = context.cookies()

            cookies_dict = {}
            for c in playwright_cookies:
                cookies_dict[c["name"]] = c["value"]

            cookie_parts = [f"{c['name']}={c['value']}" for c in playwright_cookies]
            cookie_string = "; ".join(cookie_parts)

            print(f"[cookie-fetch] Got {len(playwright_cookies)} cookies", file=sys.stderr)

            return cookie_string, cookies_dict

        finally:
            browser.close()


def _fetch_cookies_with_undetected_chrome(headless: bool = True, timeout: int = 45) -> Tuple[str, Dict]:
    """
    Use undetected-chromedriver to fetch cookies that bypass Akamai detection.

    undetected-chromedriver patches Chrome to avoid bot detection by modifying
    the browser fingerprint and removing automation indicators.
    """
    import undetected_chromedriver as uc

    options = uc.ChromeOptions()
    if headless:
        options.add_argument("--headless=new")

    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--window-size=1920,1080")

    def _detect_local_chrome_major() -> Optional[int]:
        import re
        import subprocess

        commands = (
            ["/Applications/Google Chrome.app/Contents/MacOS/Google Chrome", "--version"],
            ["google-chrome", "--version"],
            ["chromium", "--version"],
            ["chromium-browser", "--version"],
        )
        for cmd in commands:
            try:
                proc = subprocess.run(cmd, capture_output=True, text=True, timeout=5, check=False)
            except Exception:
                continue
            version_text = (proc.stdout or proc.stderr or "").strip()
            match = re.search(r"(\d+)\.", version_text)
            if match:
                try:
                    return int(match.group(1))
                except Exception:
                    pass
        return None

    driver = None
    # Was int(os.getenv("HD_CHROME_VERSION", "0")), which raises ValueError on
    # anything non-numeric -- an empty string, or a full version like
    # "146.0.7300.1". The two other modules that read this variable catch that
    # and auto-detect; here it propagated and took the cookie refresh down. The
    # watchlist calls this, and swallows the exception, so it failed silently.
    chrome_ver = browser_identity.local_chrome_major() or _detect_local_chrome_major()

    def _start_driver():
        print("[cookie-fetch] Starting undetected Chrome...", file=sys.stderr)
        return uc.Chrome(options=options, headless=headless, version_main=chrome_ver)

    try:
        try:
            driver = _start_driver()
        except Exception as exc:
            if not _is_uc_driver_version_mismatch_error(exc):
                raise
            if not _purge_uc_cached_driver():
                raise
            expected = _uc_driver_version_from_error(str(exc))
            print(
                "[cookie-fetch] Retrying undetected Chrome after clearing stale driver "
                f"(installed Chrome={chrome_ver or 'unknown'} cached driver expected={expected or 'unknown'})",
                file=sys.stderr,
            )
            driver = _start_driver()
        driver.set_page_load_timeout(timeout)

        # Visit home page
        print("[cookie-fetch] Visiting homedepot.com...", file=sys.stderr)
        driver.get("https://www.homedepot.com")
        time.sleep(4)

        # Visit a product page to trigger full cookie setup
        print("[cookie-fetch] Loading product page...", file=sys.stderr)
        try:
            driver.get(_COOKIE_TRIGGER_URL)
            time.sleep(5)
        except Exception as e:
            print(f"[cookie-fetch] Product page error (continuing): {e}", file=sys.stderr)

        # Collect cookies
        selenium_cookies = driver.get_cookies()
        cookies_dict = {c["name"]: c["value"] for c in selenium_cookies}
        cookie_parts = [f"{c['name']}={c['value']}" for c in selenium_cookies]
        cookie_string = "; ".join(cookie_parts)

        important_cookies = ["bm_sz", "bm_sv", "_abck", "ak_bmsc"]
        found = [c for c in important_cookies if c in cookies_dict]
        print(f"[cookie-fetch] Got {len(selenium_cookies)} cookies including: {found}", file=sys.stderr)

        return cookie_string, cookies_dict

    finally:
        if driver:
            try:
                driver.quit()
            except Exception:
                pass


def fetch_fresh_cookies(
    headless: bool = True,
    use_cache: bool = True,
    force_refresh: bool = False,
) -> str:
    """
    Fetch fresh cookies for Home Depot API requests.

    Args:
        headless: Run browser in headless mode (default True)
        use_cache: Use cached cookies if available and fresh (default True)
        force_refresh: Force fetching new cookies even if cache is fresh (default False)

    Returns:
        Cookie string ready to use in HTTP headers.

    Raises:
        RuntimeError if no browser automation is available.
    """
    # Check cache first
    if use_cache and not force_refresh:
        cached = _load_cached_cookies()
        if cached:
            print("[cookie-fetch] Using cached cookies", file=sys.stderr)
            return cached["cookie_string"]

    # Try undetected-chromedriver first (best for bypassing bot detection)
    try:
        import undetected_chromedriver  # noqa: F401  -- availability probe, not a use
        print("[cookie-fetch] Using undetected-chromedriver...", file=sys.stderr)
        cookie_string, cookies_dict = _fetch_cookies_with_undetected_chrome(headless=headless)

        if use_cache:
            _save_cookies_to_cache(cookie_string, cookies_dict)

        return cookie_string

    except ImportError:
        pass
    except Exception as e:
        print(f"[cookie-fetch] undetected-chromedriver failed: {e}", file=sys.stderr)

    # Try regular Selenium
    try:
        from selenium import webdriver  # noqa: F401  -- availability probe, not a use
        print("[cookie-fetch] Using Selenium + Chrome...", file=sys.stderr)
        cookie_string, cookies_dict = _fetch_cookies_with_selenium(headless=headless)

        if use_cache:
            _save_cookies_to_cache(cookie_string, cookies_dict)

        return cookie_string

    except ImportError:
        pass

    # Try Playwright as fallback
    try:
        from playwright.sync_api import sync_playwright  # noqa: F401  -- availability probe, not a use
        print("[cookie-fetch] Using Playwright + Chromium...", file=sys.stderr)
        cookie_string, cookies_dict = _fetch_cookies_with_playwright(headless=headless)

        if use_cache:
            _save_cookies_to_cache(cookie_string, cookies_dict)

        return cookie_string

    except ImportError:
        pass

    raise RuntimeError(
        "No browser automation available. Install either:\n"
        "  pip install undetected-chromedriver (recommended)\n"
        "  pip install selenium\n"
        "  pip install playwright && playwright install chromium"
    )


def clear_cookie_cache():
    """Clear the cookie cache file."""
    if COOKIE_CACHE_FILE.exists():
        COOKIE_CACHE_FILE.unlink()
        print(f"[cookie-fetch] Cleared cache: {COOKIE_CACHE_FILE}", file=sys.stderr)


def get_cookie_cache_info() -> Optional[Dict]:
    """Get information about cached cookies."""
    cached = _load_cached_cookies()
    if not cached:
        return None

    age_seconds = time.time() - cached.get("cached_at", 0)
    return {
        "cached_at": cached.get("cached_at"),
        "age_seconds": age_seconds,
        "age_human": f"{age_seconds / 60:.1f} minutes",
        "cookie_count": len(cached.get("cookies", {})),
        "cookies": list(cached.get("cookies", {}).keys()),
        "is_fresh": age_seconds < COOKIE_MAX_AGE_SECONDS,
    }


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Fetch Home Depot cookies")
    parser.add_argument("--no-headless", action="store_true", help="Show browser window")
    parser.add_argument("--no-cache", action="store_true", help="Don't use cached cookies")
    parser.add_argument("--force", action="store_true", help="Force refresh even if cache is fresh")
    parser.add_argument("--clear-cache", action="store_true", help="Clear cookie cache and exit")
    parser.add_argument("--info", action="store_true", help="Show cache info and exit")
    args = parser.parse_args()

    if args.clear_cache:
        clear_cookie_cache()
        sys.exit(0)

    if args.info:
        info = get_cookie_cache_info()
        if info:
            print(json.dumps(info, indent=2))
        else:
            print("No cached cookies found")
        sys.exit(0)

    try:
        cookies = fetch_fresh_cookies(
            headless=not args.no_headless,
            use_cache=not args.no_cache,
            force_refresh=args.force,
        )
        print(f"\n--- Cookie String ({len(cookies)} chars) ---")
        print(cookies)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
