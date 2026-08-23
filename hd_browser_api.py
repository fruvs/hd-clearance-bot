#!/usr/bin/env python3
"""
Home Depot API requests via browser automation.

This module makes GraphQL requests from within a real browser to bypass
Akamai's bot detection, which ties session cookies to browser fingerprints.

Using JavaScript fetch() from the browser context ensures the TLS fingerprint
and all browser characteristics match the session.

Features:
- Parallel batch requests using Promise.all
- Multi-browser sessions with proxy support for higher throughput
- Minimized window mode (hidden but not headless) to avoid detection
- Combined product + MPI requests for full inventory/location data
"""

import atexit
import contextlib
import json
import logging
import os
import random
import re
import subprocess
import select
import shutil
import sys
import uuid
import threading
import time
import concurrent.futures
from typing import Dict, Generator, List, Optional, Tuple
import browser_identity

try:
    import fcntl  # type: ignore
except Exception:
    fcntl = None

try:
    import psutil  # type: ignore
except Exception:
    psutil = None

logger = logging.getLogger(__name__)

_PRODUCT_EXPERIENCE_NAME = os.getenv("HD_EXPERIENCE_PDP", "b2b-pip-desktop").strip() or "b2b-pip-desktop"
_MPI_EXPERIENCE_NAME = os.getenv("HD_BROWSER_MPI_EXPERIENCE", "general-merchandise").strip() or "general-merchandise"
_BROWSER_X_THD_CUSTOMER_TOKEN = (os.getenv("HD_X_THD_CUSTOMER_TOKEN") or "").strip()
_BROWSER_SVOC_ID = (os.getenv("HD_SVOC_ID") or "").strip()
_LOYALTY_PROGRAM_TIERS = [
    {"tier": "d3c70f2d-10bc-46c0-946a-198a957880f4", "program": "2"},
    {"tier": "5f596644-9457-4f0c-8c54-1db11fb26e83", "program": "7"},
    {"tier": "bc70df95-8342-41f5-b637-99b058478e2e", "program": "647"},
    {"tier": "428699cb-a8c3-432d-954b-dc957b80853a", "program": "1027"},
    {"tier": "153d3233-5135-4531-84ee-8c4d75984d6b", "program": "539"},
    {"tier": "b9369931-793d-4f55-8681-c1ff194886f6", "program": "1905"},
    {"tier": "5e47b3a2-a9d3-4fe8-9edd-5829e7ef4656", "program": "608"},
]


def _env_float(name: str, default: float) -> float:
    raw_value = (os.getenv(name) or "").strip()
    if not raw_value:
        return default
    try:
        return float(raw_value)
    except Exception:
        logger.warning("Ignoring invalid %s=%r; using default %s", name, raw_value, default)
        return default


_BROWSER_FETCH_TIMEOUT_MS = max(
    5000,
    int(_env_float("HD_BROWSER_FETCH_TIMEOUT_MS", 25000.0)),
)
_BROWSER_SCRIPT_TIMEOUT_SECS = max(
    (_BROWSER_FETCH_TIMEOUT_MS / 1000.0) + 5.0,
    _env_float("HD_BROWSER_SCRIPT_TIMEOUT_SECS", 40.0),
)
_BROWSER_DRIVER_CALL_TIMEOUT_BUFFER_SECS = max(
    2.0,
    _env_float("HD_BROWSER_DRIVER_CALL_TIMEOUT_BUFFER_SECS", 8.0),
)
_BROWSER_QUIT_TIMEOUT_SECS = max(
    1.0,
    _env_float("HD_BROWSER_QUIT_TIMEOUT_SECS", 8.0),
)


def _get_uc_version_main() -> Optional[int]:
    """
    Chrome major to pin undetected-chromedriver to, or None to let it decide.

    Delegates to browser_identity, which is the single source for this and
    caches the answer -- these detectors shell out to the Chrome binary, and
    this is called once per browser worker. There were four near-identical
    copies of this logic, disagreeing about how to treat a malformed
    HD_CHROME_VERSION.
    """
    return browser_identity.local_chrome_major()


def _uc_support_dir() -> str:
    return os.path.join(
        os.path.expanduser("~"),
        "Library",
        "Application Support",
        "undetected_chromedriver",
    )


def _uc_cached_driver_path() -> str:
    return os.path.join(_uc_support_dir(), "undetected_chromedriver")


def _is_uc_driver_version_mismatch_error(exc: Exception) -> bool:
    message = str(exc).lower()
    return (
        "session not created" in message
        and "chromedriver only supports chrome version" in message
    )


def _purge_uc_cached_driver() -> bool:
    cached_driver = _uc_cached_driver_path()
    try:
        if os.path.exists(cached_driver):
            os.remove(cached_driver)
            logger.warning("Removed stale undetected_chromedriver cache at %s", cached_driver)
            return True
    except Exception:
        logger.exception("Failed to remove stale undetected_chromedriver cache at %s", cached_driver)
    return False


@contextlib.contextmanager
def _uc_startup_lock():
    if fcntl is None:
        yield
        return
    support_dir = _uc_support_dir()
    os.makedirs(support_dir, exist_ok=True)
    lock_path = os.path.join(support_dir, ".startup.lock")
    with open(lock_path, "a+", encoding="utf-8") as lock_fp:
        fcntl.flock(lock_fp.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_fp.fileno(), fcntl.LOCK_UN)

# GraphQL query for product info
PRODUCT_QUERY = """
query productClientOnlyProduct($itemId: String!, $loyaltyMembershipInput: LoyaltyMembershipInput, $storeId: String, $isBrandPricingPolicyCompliant: Boolean, $zipCode: String) {
  product(itemId: $itemId, loyaltyMembershipInput: $loyaltyMembershipInput) {
    itemId
    identifiers {
      canonicalUrl
      brandName
      productLabel
      storeSkuNumber
      upc
    }
    media {
      images {
        url
        type
        sizes
      }
    }
    pricing(storeId: $storeId, isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant) {
      value
      original
      clearance {
        value
        dollarOff
        percentageOff
      }
    }
    fulfillment(storeId: $storeId, zipCode: $zipCode) {
      fulfillmentOptions {
        fulfillable
        type
        services {
          type
          locations {
            locationId
            inventory {
              isOutOfStock
              quantity
              isInStock
            }
          }
        }
      }
      anchorStoreStatus
      anchorStoreStatusType
    }
  }
}
"""

# MPI query for detailed stock and pricing
MPI_QUERY = """
query mediaPriceInventory($excludeInventory: Boolean = false, $isBrandPricingPolicyCompliant: Boolean!, $itemIds: [String!]!, $storeId: String!) {
  mediaPriceInventory(
    itemIds: $itemIds
    storeId: $storeId
    isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant
  ) {
    productDetailsList {
      itemId
      imageLocation
      onlineInventory @skip(if: $excludeInventory) {
        enableItem
        totalQuantity
      }
      pricing(isBrandPricingPolicyCompliant: $isBrandPricingPolicyCompliant) {
        alternate {
          unit {
            value
            caseUnitOfMeasure
          }
        }
        value
        unitOfMeasure
        original
        message
        mapAboveOriginalPrice
        mapDetail {
          percentageOff
          dollarOff
          mapPolicy
        }
      }
      storeInventory @skip(if: $excludeInventory) {
        enableItem
        totalQuantity
      }
    }
  }
}
"""


def _browser_script_timeout_for_requests(request_count: int) -> float:
    # Large batches still run concurrently, but serialization and callback
    # marshalling add a bit of overhead beyond the per-fetch timeout.
    extra_secs = min(10.0, max(0, int(request_count) - 1) * 0.25)
    return max(
        _BROWSER_SCRIPT_TIMEOUT_SECS,
        (_BROWSER_FETCH_TIMEOUT_MS / 1000.0) + 5.0 + extra_secs,
    )


def _build_product_variables(item_id: str, store_id: str, zip_code: str) -> dict:
    return {
        "isBrandPricingPolicyCompliant": True,
        "itemId": str(item_id),
        "loyaltyMembershipInput": {
            "svocID": _BROWSER_SVOC_ID,
            "programTiers": list(_LOYALTY_PROGRAM_TIERS),
        },
        "storeId": str(store_id),
        "zipCode": str(zip_code),
    }


def _build_browser_request_headers(experience_name: str) -> dict:
    headers = {
        "accept": "*/*",
        "content-type": "application/json",
        "x-customer-role": "ADMIN",
        "x-customer-type": "B2B",
        "x-debug": "false",
        "x-experience-name": experience_name,
        "x-hd-dc": "beta",
    }
    if _BROWSER_X_THD_CUSTOMER_TOKEN:
        headers["x-thd-customer-token"] = _BROWSER_X_THD_CUSTOMER_TOKEN
    return headers


def _graphql_fetch_js_helpers() -> str:
    product_headers = json.dumps(_build_browser_request_headers(_PRODUCT_EXPERIENCE_NAME))
    mpi_headers = json.dumps(_build_browser_request_headers(_MPI_EXPERIENCE_NAME))
    return f"""
        const FETCH_TIMEOUT_MS = {_BROWSER_FETCH_TIMEOUT_MS};
        const PRODUCT_REQUEST_HEADERS = {product_headers};
        const MPI_REQUEST_HEADERS = {mpi_headers};

        const requestHeadersForPayload = (payload) => {{
            if (payload && payload.operationName === 'productClientOnlyProduct') {{
                return PRODUCT_REQUEST_HEADERS;
            }}
            return MPI_REQUEST_HEADERS;
        }};

        const fetchGraphQL = async (payload) => {{
            const controller = new AbortController();
            const timeoutId = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
            try {{
                const response = await fetch('https://www.homedepot.com/federation-gateway/graphql?opname=' + payload.operationName, {{
                    method: 'POST',
                    headers: requestHeadersForPayload(payload),
                    body: JSON.stringify(payload),
                    credentials: 'include',
                    signal: controller.signal,
                }});
                const data = await response.json();
                return {{
                    status: response.status,
                    ok: response.ok,
                    data: data
                }};
            }} catch (error) {{
                const isTimeout = Boolean(error) && (
                    error.name === 'AbortError' ||
                    String(error).toLowerCase().includes('aborted')
                );
                return {{
                    status: 0,
                    ok: false,
                    error: isTimeout
                        ? `Timed out after ${{FETCH_TIMEOUT_MS}}ms`
                        : String(error)
                }};
            }} finally {{
                clearTimeout(timeoutId);
            }}
        }};
    """


def _execute_async_browser_script(driver, js_body: str, *, request_count: int = 1):
    script_timeout_secs = _browser_script_timeout_for_requests(request_count)
    driver.set_script_timeout(script_timeout_secs)
    wrapped_script = f"""
    const done = arguments[arguments.length - 1];
    (async () => {{
        try {{
            const value = await (async () => {{
{js_body}
            }})();
            done({{ ok: true, value }});
        }} catch (error) {{
            done({{
                ok: false,
                error: String(error),
            }});
        }}
    }})();
    """

    result = _run_webdriver_call_with_timeout(
        driver,
        operation_name="execute_async_script",
        timeout_secs=script_timeout_secs + _BROWSER_DRIVER_CALL_TIMEOUT_BUFFER_SECS,
        func=lambda: driver.execute_async_script(wrapped_script),
    )
    if isinstance(result, dict) and result.get("ok"):
        return result.get("value")
    if isinstance(result, dict) and result.get("error"):
        raise RuntimeError(result["error"])
    raise RuntimeError("Browser script returned an unexpected result")


def _make_combined_browser_request(driver, item_id: str, store_id: str, zip_code: str, debug_callback=None) -> dict:
    """
    Make both product and MPI requests in parallel from within the browser.
    Returns combined result with product data and MPI inventory/pricing.
    """
    product_payload = {
        "operationName": "productClientOnlyProduct",
        "variables": _build_product_variables(item_id, store_id, zip_code),
        "query": PRODUCT_QUERY,
    }

    mpi_payload = {
        "operationName": "mediaPriceInventory",
        "variables": {
            "excludeInventory": False,
            "isBrandPricingPolicyCompliant": True,
            "itemIds": [str(item_id)],
            "storeId": str(store_id),
        },
        "query": MPI_QUERY,
    }

    if debug_callback:
        debug_callback(f"[browser-api] REQUEST store={store_id} zip={zip_code} (product+MPI)")

    js_code = f"""
        const productPayload = {json.dumps(product_payload)};
        const mpiPayload = {json.dumps(mpi_payload)};

{_graphql_fetch_js_helpers()}

        const [productResult, mpiResult] = await Promise.all([
            fetchGraphQL(productPayload),
            fetchGraphQL(mpiPayload)
        ]);

        return {{
            product: productResult,
            mpi: mpiResult
        }};
    """

    result = _execute_async_browser_script(driver, js_code, request_count=2)

    if debug_callback:
        prod_status = result.get('product', {}).get('status', 0)
        mpi_status = result.get('mpi', {}).get('status', 0)
        debug_callback(f"[browser-api] RESPONSE store={store_id} product_status={prod_status} mpi_status={mpi_status}")

    return result


def _make_batch_combined_request(driver, item_id: str, store_zip_pairs: List[Tuple[str, str]], debug_callback=None) -> List[dict]:
    """
    Make combined product+MPI requests for multiple stores in parallel.
    Uses Promise.all to execute all requests concurrently.
    """
    requests_data = []
    for store_id, zip_code in store_zip_pairs:
        requests_data.append({
            "storeId": str(store_id),
            "zipCode": str(zip_code),
            "productPayload": {
                "operationName": "productClientOnlyProduct",
                "variables": _build_product_variables(item_id, store_id, zip_code),
                "query": PRODUCT_QUERY,
            },
            "mpiPayload": {
                "operationName": "mediaPriceInventory",
                "variables": {
                    "excludeInventory": False,
                    "isBrandPricingPolicyCompliant": True,
                    "itemIds": [str(item_id)],
                    "storeId": str(store_id),
                },
                "query": MPI_QUERY,
            }
        })

    if debug_callback:
        debug_callback(f"[browser-api] BATCH REQUEST: {len(requests_data)} stores (product+MPI each)")

    js_code = f"""
        const requestsData = {json.dumps(requests_data)};

{_graphql_fetch_js_helpers()}

        // Create all promises (2 per store: product + MPI)
        const allPromises = requestsData.map(async (req, idx) => {{
            const [productResult, mpiResult] = await Promise.all([
                fetchGraphQL(req.productPayload),
                fetchGraphQL(req.mpiPayload)
            ]);
            return {{
                idx: idx,
                storeId: req.storeId,
                zipCode: req.zipCode,
                product: productResult,
                mpi: mpiResult
            }};
        }});

        return await Promise.all(allPromises);
    """

    results = _execute_async_browser_script(
        driver,
        js_code,
        request_count=max(1, len(requests_data) * 2),
    )

    if debug_callback:
        success_count = sum(1 for r in results if r.get('product', {}).get('ok'))
        debug_callback(f"[browser-api] BATCH RESPONSE: {success_count}/{len(results)} succeeded")

    return results


def _get_resource_saving_args():
    """
    Return Chrome arguments that reduce memory and CPU usage for browser automation.

    IMPORTANT: Most resource-saving args trigger Akamai bot detection (206 GenericError).
    Tested and found problematic:
    - --disable-gpu: causes "Failed to fetch"
    - --disable-extensions: causes 206
    - --disable-translate: causes 206
    - --disable-sync: causes 206
    - --disable-default-apps: causes 206

    Only these minimal args are safe:
    """
    return [
        # Essential for Docker/Linux compatibility
        "--no-sandbox",
        "--disable-dev-shm-usage",
    ]


def _is_page_load_timeout(exc: Exception) -> bool:
    message = str(exc).lower()
    return (
        exc.__class__.__name__ == "TimeoutException"
        or "timed out receiving message from renderer" in message
        or ("timeout" in message and "renderer" in message)
    )


def _is_transient_warmup_error(exc: Exception) -> bool:
    if _is_page_load_timeout(exc):
        return True
    message = str(exc).lower()
    return any(
        marker in message
        for marker in (
            "net::err_connection_closed",
            "net::err_connection_reset",
            "net::err_connection_timed_out",
            "net::err_tunnel_connection_failed",
            "net::err_proxy_connection_failed",
        )
    )


def _is_transient_browser_session_error(exc: Exception) -> bool:
    message = str(exc).lower()
    return any(
        marker in message
        for marker in (
            "no such window",
            "target window already closed",
            "web view not found",
            "invalid session id",
            "session deleted because of page crash",
            "tab crashed",
        )
    )


def _is_retryable_warmup_session_error(exc: Exception) -> bool:
    message = str(exc).lower()
    return "warmup hit a renderer timeout and left the session unstable" in message


def _summarize_webdriver_exception(exc: Exception) -> str:
    """
    Keep Selenium/WebDriver messages readable in logs.

    Selenium often embeds a full native Stacktrace into `str(exc)`, which turns
    a handled transient retry into pages of noisy log output. Preserve the
    primary failure reason while stripping the embedded driver stack dump.
    """
    message = str(exc).strip()
    if not message:
        return exc.__class__.__name__
    if "Stacktrace:" in message:
        message = message.split("Stacktrace:", 1)[0].rstrip()
    message = re.sub(r"\s+", " ", message).strip()
    return message or exc.__class__.__name__


def _warmup_browser_session(
    driver,
    url: str = "https://www.homedepot.com",
    pause_secs: float = 2.0,
    *,
    fail_on_timeout: bool = False,
) -> None:
    """
    Warm the session on a first-party page so subsequent fetch() calls have the
    correct origin/cookies. Chrome occasionally stalls on page load; if the
    origin is already in-flight, stop loading and continue with the session.
    """
    logger.info("Opening homedepot.com...")
    saw_page_load_timeout = False
    for attempt in range(1, 3):
        try:
            driver.get(url)
            break
        except Exception as exc:
            if not _is_transient_warmup_error(exc):
                raise
            if _is_page_load_timeout(exc):
                saw_page_load_timeout = True
                logger.warning(
                    "Browser warmup timed out for %s on attempt %s/2; retrying after stopping the partial load: %s",
                    url,
                    attempt,
                    _summarize_webdriver_exception(exc),
                )
            else:
                logger.warning(
                    "Browser warmup hit a transient network error for %s on attempt %s/2; retrying warmup once: %s",
                    url,
                    attempt,
                    _summarize_webdriver_exception(exc),
                )
            try:
                driver.execute_script("window.stop();")
            except Exception:
                pass
            if attempt == 2:
                if not _is_page_load_timeout(exc):
                    raise RuntimeError(
                        "Browser warmup failed for "
                        f"{url} after {attempt} attempts: {_summarize_webdriver_exception(exc)}"
                    ) from exc
                logger.warning(
                    "Browser warmup could not fully load %s after a transient error; continuing with the current session.",
                    url,
                )
                break
            time.sleep(1.0)
    if saw_page_load_timeout and fail_on_timeout:
        raise RuntimeError(
            "Browser warmup hit a renderer timeout and left the session unstable; rotating to a new session/proxy."
        )
    time.sleep(max(0.0, float(pause_secs)))


# ─── Local Proxy Forwarder for Authenticated Proxies ──────────────────────────
# Chrome doesn't support authenticated proxies (user:pass@host:port) natively.
# We spawn a local proxy forwarder that handles the authentication.

def _close_process_streams(process: subprocess.Popen) -> None:
    for stream_name in ("stdout", "stderr", "stdin"):
        try:
            stream = getattr(process, stream_name, None)
            if stream:
                stream.close()
        except Exception:
            pass


def _stop_process(process: subprocess.Popen) -> None:
    try:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except Exception:
                process.kill()
                process.wait(timeout=2)
    except Exception:
        pass
    finally:
        _close_process_streams(process)


def _terminate_pid_tree(pid: Optional[int], *, grace_seconds: float = 1.5) -> None:
    if not pid:
        return
    if psutil is not None:
        try:
            proc = psutil.Process(int(pid))
        except Exception:
            proc = None
        if proc is not None:
            procs = [proc]
            try:
                procs.extend(proc.children(recursive=True))
            except Exception:
                pass
            for child in reversed(procs):
                try:
                    child.terminate()
                except Exception:
                    pass
            gone, alive = psutil.wait_procs(procs, timeout=max(0.1, grace_seconds))
            for child in alive:
                try:
                    child.kill()
                except Exception:
                    pass
            try:
                psutil.wait_procs(alive, timeout=max(0.1, grace_seconds))
            except Exception:
                pass
            return
    try:
        os.kill(int(pid), 15)
        time.sleep(max(0.1, grace_seconds))
    except Exception:
        pass
    try:
        os.kill(int(pid), 9)
    except Exception:
        pass


def _close_driver_command_executor(driver) -> None:
    try:
        executor = getattr(driver, "command_executor", None)
        close = getattr(executor, "close", None)
        if callable(close):
            close()
    except Exception:
        pass


def _safe_quit_driver(driver, timeout_secs: float = _BROWSER_QUIT_TIMEOUT_SECS) -> None:
    service = getattr(driver, "service", None)
    service_process = getattr(service, "process", None)
    service_pid = getattr(service_process, "pid", None)
    quit_error = None

    def _do_quit() -> None:
        nonlocal quit_error
        try:
            driver.quit()
        except Exception as exc:
            quit_error = exc

    quit_thread = threading.Thread(
        target=_do_quit,
        name="webdriver-quit",
        daemon=True,
    )
    quit_thread.start()
    quit_thread.join(max(0.1, float(timeout_secs)))
    if quit_thread.is_alive():
        logger.warning(
            "WebDriver quit hung after %.1fs; force-stopping service pid=%s",
            float(timeout_secs),
            service_pid,
        )
        _close_driver_command_executor(driver)
        _terminate_pid_tree(service_pid)
        return
    _close_driver_command_executor(driver)
    if quit_error is not None:
        logger.debug("WebDriver quit raised: %s", quit_error)


def _run_webdriver_call_with_timeout(driver, *, operation_name: str, timeout_secs: float, func):
    service = getattr(driver, "service", None)
    service_process = getattr(service, "process", None)
    service_pid = getattr(service_process, "pid", None)
    outcome = {"result": None, "error": None}

    def _invoke() -> None:
        try:
            outcome["result"] = func()
        except Exception as exc:
            outcome["error"] = exc

    worker = threading.Thread(
        target=_invoke,
        name=f"webdriver-{operation_name}",
        daemon=True,
    )
    worker.start()
    worker.join(max(0.1, float(timeout_secs)))
    if worker.is_alive():
        logger.warning(
            "WebDriver %s hung after %.1fs; force-stopping service pid=%s",
            operation_name,
            float(timeout_secs),
            service_pid,
        )
        _close_driver_command_executor(driver)
        _terminate_pid_tree(service_pid)
        raise TimeoutError(f"WebDriver {operation_name} hung after {float(timeout_secs):.1f}s")
    if outcome["error"] is not None:
        raise outcome["error"]
    return outcome["result"]


def _start_local_proxy_forwarder(upstream_proxy: str, local_port: int = 0) -> Tuple[int, any]:
    """
    Start a local proxy server that forwards requests to an authenticated upstream proxy.
    Returns (local_port, process).
    """
    script_dir = os.path.dirname(os.path.abspath(__file__))
    forwarder_script = os.path.join(script_dir, "local_proxy_forwarder.py")

    if not os.path.exists(forwarder_script):
        raise RuntimeError(f"local_proxy_forwarder.py not found at {forwarder_script}")

    cmd = [
        sys.executable, forwarder_script,
        "--port", str(local_port),
        "--upstream", upstream_proxy,
    ]

    # Metered residential bandwidth is a budget, and a budget you cannot read
    # while spending it is not a budget. Each forwarder tallies its own bytes
    # into this directory; the caller sums the files.
    usage_dir = os.getenv("PROXY_USAGE_DIR", "").strip()
    if usage_dir:
        try:
            os.makedirs(usage_dir, exist_ok=True)
            cmd += ["--usage-file", os.path.join(usage_dir, f"fwd-{uuid.uuid4().hex}.json")]
        except OSError:
            pass

    process = subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )

    # Wait for the forwarder to report its port
    actual_port = local_port
    try:
        ready = select.select([process.stderr], [], [], 5.0)
        if ready[0]:
            line = process.stderr.readline().decode().strip()
            if line.startswith("READY:"):
                actual_port = int(line.split(":")[1])
    except:
        pass

    if actual_port <= 0:
        _stop_process(process)
        raise RuntimeError("local_proxy_forwarder failed to report a listening port")

    return actual_port, process


class LocalProxyManager:
    """Manages local proxy forwarders for authenticated upstream proxies."""

    def __init__(self):
        self.proxies: Dict[str, Tuple[int, any]] = {}  # upstream -> (local_port, process)
        self._lock = threading.Lock()

    def get_local_proxy(self, upstream_proxy: str) -> str:
        """Get or create a local proxy for the given upstream proxy.
        Returns the local proxy URL (http://127.0.0.1:port)
        """
        stale_process = None
        with self._lock:
            existing = self.proxies.get(upstream_proxy)
            if existing is not None:
                local_port, process = existing
                # Check if process is still running
                if process.poll() is None:
                    return f"http://127.0.0.1:{local_port}"
                # Process died, remove it and stop it outside the lock.
                del self.proxies[upstream_proxy]
                stale_process = process
        if stale_process is not None:
            _stop_process(stale_process)

        # Start outside lock so distinct proxies can bootstrap concurrently.
        local_port, process = _start_local_proxy_forwarder(upstream_proxy)

        with self._lock:
            existing = self.proxies.get(upstream_proxy)
            if existing is not None and existing[1].poll() is None:
                _stop_process(process)
                return f"http://127.0.0.1:{existing[0]}"
            if existing is not None:
                _stop_process(existing[1])
            self.proxies[upstream_proxy] = (local_port, process)
            return f"http://127.0.0.1:{local_port}"

    def cleanup(self):
        """Stop all local proxy processes."""
        with self._lock:
            for _upstream, (_port, process) in self.proxies.items():
                _stop_process(process)
            self.proxies.clear()


# Global proxy manager instance
_browser_proxy_manager: Optional[LocalProxyManager] = None


def _get_browser_proxy_manager() -> LocalProxyManager:
    global _browser_proxy_manager
    if _browser_proxy_manager is None:
        _browser_proxy_manager = LocalProxyManager()
    return _browser_proxy_manager


def _cleanup_proxy_manager():
    """Cleanup function to stop all local proxy forwarders on exit."""
    global _browser_proxy_manager
    if _browser_proxy_manager is not None:
        _browser_proxy_manager.cleanup()


# Register cleanup on module exit
atexit.register(_cleanup_proxy_manager)


def _system_chromedriver() -> Optional[str]:
    """
    Path to a chromedriver the machine can actually execute, or None.

    undetected_chromedriver downloads its own driver and does not consider the
    host architecture: on arm64 it fetched an x86-64 binary, which exited
    immediately with status 255 and surfaced as the useless "Service ...
    unexpectedly exited". The image already ships a matching aarch64 driver, so
    the fix is to point uc at it rather than let it choose.

    Selenium needs the same answer for the same reason -- it was constructed
    with no Service at all, so its fallback failed with "Unable to obtain driver
    for chrome" and the two errors together hid a plain architecture mismatch.
    """
    candidates = [
        os.getenv("CHROMEDRIVER_PATH", "").strip(),
        "/usr/bin/chromedriver",
        "/usr/lib/chromium/chromedriver",
        "/usr/lib/chromium-browser/chromedriver",
    ]
    for path in candidates:
        if path and os.path.exists(path) and os.access(path, os.X_OK):
            return path
    return None


def _uc_writable_driver() -> Optional[str]:
    """
    A private, writable copy of the system chromedriver for uc to patch.

    undetected_chromedriver rewrites the driver binary in place to strip the
    markers Selenium leaves behind -- that patching is the whole point of the
    library. Pointed straight at /usr/bin/chromedriver it fails with
    "Permission denied", because the packaged driver is root-owned and the
    container runs unprivileged.

    Copying once into the app's own cache keeps uc's anti-detection working
    while still using the architecture-correct driver from the image, rather
    than the x86-64 one uc downloads for itself on arm64.
    """
    system = _system_chromedriver()
    if not system:
        return None

    cache_dir = os.getenv(
        "UC_DRIVER_CACHE_DIR",
        os.path.join(os.path.expanduser("~"), ".cache", "hd-chromedriver"),
    )
    target = os.path.join(cache_dir, "chromedriver")
    try:
        os.makedirs(cache_dir, exist_ok=True)
        # Re-copy when the packaged driver is newer, so an image rebuild that
        # ships a new Chromium does not leave a stale driver behind it.
        if (not os.path.exists(target)
                or os.path.getmtime(system) > os.path.getmtime(target)):
            shutil.copy2(system, target)
            os.chmod(target, 0o755)
        return target
    except OSError as exc:
        logger.warning("Could not stage a writable chromedriver (%s); uc will use its own", exc)
        return None


def _create_selenium_browser(headless: bool, minimized: bool, actual_proxy: Optional[str]):
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options

    options = Options()
    options.page_load_strategy = "eager"
    if headless:
        options.add_argument("--headless=new")

    for arg in _get_resource_saving_args():
        options.add_argument(arg)

    options.add_argument("--window-size=1920,1080")
    # Only override the User-Agent when we can make it match the binary that is
    # actually running. A launched Chrome produces its own TLS handshake, so
    # claiming a different version here recreates the exact mismatch that made
    # the API return 206. No override is the safe default: an untouched browser
    # is self-consistent by construction.
    _local_ua = browser_identity.local_chrome_user_agent()
    if _local_ua:
        options.add_argument(f"--user-agent={_local_ua}")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option("useAutomationExtension", False)
    options.add_argument("--disable-blink-features=AutomationControlled")

    if actual_proxy:
        options.add_argument(f"--proxy-server={actual_proxy}")

    driver_path = _system_chromedriver()
    if driver_path:
        from selenium.webdriver.chrome.service import Service

        driver = webdriver.Chrome(options=options, service=Service(executable_path=driver_path))
    else:
        driver = webdriver.Chrome(options=options)

    if minimized and not headless:
        try:
            driver.minimize_window()
        except Exception:
            pass

    return driver


def _create_browser(
    headless: bool = False,
    minimized: bool = True,
    proxy: str = None,
    proxy_manager: Optional[LocalProxyManager] = None,
):
    """
    Create a browser instance with optional proxy support.

    Args:
        headless: Run in headless mode (will be detected by Akamai)
        minimized: Start window minimized (hidden but not headless)
        proxy: Proxy URL (e.g., "http://user:pass@host:port")

    Returns:
        WebDriver instance
    """
    # Get resource-saving arguments
    resource_args = _get_resource_saving_args()

    # Handle authenticated proxies via local forwarder
    # Chrome doesn't support user:pass@host:port natively
    actual_proxy = None
    if proxy:
        if '@' in proxy:
            # Authenticated proxy - use local forwarder
            manager = proxy_manager or _get_browser_proxy_manager()
            local_proxy_url = manager.get_local_proxy(proxy)
            from urllib.parse import urlparse
            parsed = urlparse(local_proxy_url)
            actual_proxy = f"{parsed.hostname}:{parsed.port}"
        else:
            # Non-authenticated proxy - use directly
            actual_proxy = proxy

    uc_startup_error = None
    try:
        import undetected_chromedriver as uc

        options = uc.ChromeOptions()
        options.page_load_strategy = "eager"
        if headless:
            options.add_argument("--headless=new")

        # Apply resource-saving arguments to reduce CPU/RAM usage
        for arg in resource_args:
            options.add_argument(arg)

        # Add proxy if provided
        if actual_proxy:
            options.add_argument(f"--proxy-server={actual_proxy}")

        chrome_ver = _get_uc_version_main()
        # Hand uc the system driver when there is one. Left to itself it
        # downloads a build for the wrong architecture and dies on startup.
        uc_kwargs = {}
        driver_path = _uc_writable_driver()
        if driver_path:
            uc_kwargs["driver_executable_path"] = driver_path
        with _uc_startup_lock():
            try:
                driver = uc.Chrome(options=options, headless=headless,
                                   version_main=chrome_ver, **uc_kwargs)
            except Exception as exc:
                if not _is_uc_driver_version_mismatch_error(exc):
                    raise
                if not _purge_uc_cached_driver():
                    raise
                logger.warning(
                    "Retrying undetected_chromedriver startup after clearing cached driver "
                    "(detected local Chrome %s)",
                    chrome_ver or "unknown",
                )
                driver = uc.Chrome(options=options, headless=headless,
                                   version_main=chrome_ver, **uc_kwargs)

        # Minimize window after page load (safer than off-screen positioning)
        if minimized and not headless:
            try:
                driver.minimize_window()
            except:
                pass

        return driver

    except ImportError:
        pass
    except Exception as exc:
        uc_startup_error = exc
        logger.warning("undetected_chromedriver startup failed; falling back to selenium: %s", exc)

    try:
        return _create_selenium_browser(headless, minimized, actual_proxy)
    except Exception as exc:
        if uc_startup_error is not None:
            raise RuntimeError(
                "Browser startup failed via both undetected_chromedriver and selenium. "
                f"uc_error={uc_startup_error}; selenium_error={exc}"
            ) from exc
        raise


def _recreate_browser_session(
    driver,
    *,
    headless: bool,
    minimized: bool,
    proxy: Optional[str],
    proxy_manager: Optional[LocalProxyManager],
):
    if driver is not None:
        _safe_quit_driver(driver)
    new_driver = _create_browser(
        headless=headless,
        minimized=minimized,
        proxy=proxy,
        proxy_manager=proxy_manager,
    )
    new_driver.set_page_load_timeout(30)
    _warmup_browser_session(new_driver, fail_on_timeout=True)
    return new_driver


def _warmup_or_recreate_browser_session(
    driver,
    *,
    headless: bool,
    minimized: bool,
    proxy: Optional[str],
    proxy_manager: Optional["LocalProxyManager"],
):
    try:
        _warmup_browser_session(driver, fail_on_timeout=True)
        return driver
    except Exception as exc:
        if not (
            _is_transient_browser_session_error(exc)
            or _is_retryable_warmup_session_error(exc)
        ):
            raise
        logger.warning(
            "Browser session became invalid during warmup via %s; recreating session and retrying once: %s",
            "proxy" if proxy else "direct",
            _summarize_webdriver_exception(exc),
        )
        return _recreate_browser_session(
            driver,
            headless=headless,
            minimized=minimized,
            proxy=proxy,
            proxy_manager=proxy_manager,
        )


def _parse_mpi_result(mpi_data: dict, item_id: str) -> dict:
    """Parse MPI response to extract stock and pricing."""
    result = {
        "stock": None,
        "value": None,
        "original": None,
        "dollarOff": None,
        "percentageOff": None,
    }

    if not mpi_data or not mpi_data.get("ok"):
        return result

    try:
        data = mpi_data.get("data", {})
        pdl = data.get("data", {}).get("mediaPriceInventory", {}).get("productDetailsList", [])

        if not pdl:
            return result

        # Find matching item
        target = None
        for pd in pdl:
            if str(pd.get("itemId")) == str(item_id):
                target = pd
                break
        if target is None and pdl:
            target = pdl[0]

        if not target:
            return result

        # Extract store inventory
        store_inv = target.get("storeInventory", {})
        if store_inv and store_inv.get("totalQuantity") is not None:
            result["stock"] = int(store_inv.get("totalQuantity"))

        # Extract pricing
        pricing = target.get("pricing", {})
        if pricing:
            if pricing.get("value") is not None:
                result["value"] = pricing.get("value")
            if pricing.get("original") is not None:
                result["original"] = pricing.get("original")

            map_detail = pricing.get("mapDetail", {})
            if map_detail:
                if map_detail.get("dollarOff") is not None:
                    result["dollarOff"] = map_detail.get("dollarOff")
                if map_detail.get("percentageOff") is not None:
                    result["percentageOff"] = map_detail.get("percentageOff")

    except Exception:
        pass

    return result


def _summarize_graphql_product_failure(payload: dict | None) -> str:
    if not isinstance(payload, dict):
        return "No product data"
    errors = payload.get("errors")
    if isinstance(errors, list):
        messages = []
        for error in errors:
            if isinstance(error, dict):
                message = error.get("message")
                if message:
                    messages.append(str(message).strip())
            elif error:
                messages.append(str(error).strip())
        if messages:
            return "; ".join(messages[:3])[:300]
    if errors:
        return str(errors)[:300]
    return "No product data"


def fetch_products_batch(
    item_id: str,
    store_zip_pairs: List[Tuple[str, str]],
    headless: bool = False,
    minimized: bool = True,
    batch_size: int = 20,
    delay_between_batches: float = 0.3,
    debug_callback=None,
    proxy: str = None,
) -> Generator[dict, None, None]:
    """
    Fetch product + MPI info for multiple stores using a single browser session.

    Args:
        item_id: The item ID to query
        store_zip_pairs: List of (store_id, zip_code) tuples
        headless: Run in headless mode (NOT recommended - will be blocked)
        minimized: Start browser minimized (hidden but not headless)
        batch_size: Number of parallel requests per batch (default 20)
        delay_between_batches: Seconds to wait between batches
        debug_callback: Optional callback for debug logging
        proxy: Optional proxy URL (e.g., "http://user:pass@host:port")

    Yields:
        Result dicts with store_id, zip_code, product data, mpi data, and success flag
    """
    driver = None
    session_proxy_manager = LocalProxyManager() if (proxy and "@" in proxy) else None
    try:
        logger.info("Starting browser session (proxy=%s)...", "yes" if proxy else "direct")
        driver = _create_browser(
            headless=headless,
            minimized=minimized,
            proxy=proxy,
            proxy_manager=session_proxy_manager,
        )
        driver.set_page_load_timeout(30)

        try:
            driver = _warmup_or_recreate_browser_session(
                driver,
                headless=headless,
                minimized=minimized,
                proxy=proxy,
                proxy_manager=session_proxy_manager,
            )
        except Exception as exc:
            logger.warning(
                "Browser session warmup failed for %d store(s) via %s: %s",
                len(store_zip_pairs),
                "proxy" if proxy else "direct",
                exc,
            )
            for store_id, zip_code in store_zip_pairs:
                yield {
                    "store_id": store_id,
                    "zip_code": zip_code,
                    "error": str(exc),
                    "success": False,
                    "proxy": proxy,
                }
            return

        # Process in batches
        total = len(store_zip_pairs)
        num_batches = (total + batch_size - 1) // batch_size

        for batch_idx in range(num_batches):
            start = batch_idx * batch_size
            end = min(start + batch_size, total)
            batch = store_zip_pairs[start:end]

            logger.info("Batch %d/%d: stores %d-%d/%d", batch_idx+1, num_batches, start+1, end, total)

            results = None
            batch_error = None
            for attempt in range(2):
                try:
                    results = _make_batch_combined_request(driver, item_id, batch, debug_callback)
                    batch_error = None
                    break
                except Exception as exc:
                    batch_error = exc
                    if attempt == 1 or not _is_transient_browser_session_error(exc):
                        break
                    logger.warning(
                        "Browser session died during batch %d/%d for %d store(s); recreating session and retrying once: %s",
                        batch_idx + 1,
                        num_batches,
                        len(batch),
                        exc,
                    )
                    driver = _recreate_browser_session(
                        driver,
                        headless=headless,
                        minimized=minimized,
                        proxy=proxy,
                        proxy_manager=session_proxy_manager,
                    )

            if batch_error is not None:
                for store_id, zip_code in batch:
                    yield {
                        "store_id": store_id,
                        "zip_code": zip_code,
                        "error": str(batch_error),
                        "success": False,
                        "proxy": proxy,
                    }
            else:
                for result in results:
                    store_id = result.get("storeId")
                    zip_code = result.get("zipCode")
                    product_result = result.get("product", {})
                    mpi_result = result.get("mpi", {})

                    if product_result.get("ok") and product_result.get("data"):
                        data = product_result["data"]
                        if "data" in data and data["data"].get("product"):
                            # Parse MPI for stock/pricing
                            mpi_parsed = _parse_mpi_result(mpi_result, item_id)

                            yield {
                                "store_id": store_id,
                                "zip_code": zip_code,
                                "product": data["data"]["product"],
                                "mpi": mpi_parsed,
                                "success": True,
                                "proxy": proxy,
                            }
                        else:
                            yield {
                                "store_id": store_id,
                                "zip_code": zip_code,
                                "error": _summarize_graphql_product_failure(data),
                                "success": False,
                                "proxy": proxy,
                            }
                    else:
                        yield {
                            "store_id": store_id,
                            "zip_code": zip_code,
                            "error": product_result.get("error", f"HTTP {product_result.get('status')}"),
                            "success": False,
                            "proxy": proxy,
                        }

            if batch_idx < num_batches - 1:
                time.sleep(delay_between_batches)

    finally:
        if driver:
            _safe_quit_driver(driver)
        if session_proxy_manager:
            session_proxy_manager.cleanup()


def fetch_multiple_items_batch(
    item_store_zip_list: List[Tuple[str, str, str]],
    headless: bool = False,
    minimized: bool = True,
    batch_size: int = 20,
    delay_between_batches: float = 0.3,
    debug_callback=None,
    proxy: str = None,
) -> Generator[dict, None, None]:
    """
    Fetch product + MPI info for multiple different items at different stores
    using a single browser session. Designed for watchlist monitoring.

    Args:
        item_store_zip_list: List of (item_id, store_id, zip_code) tuples
        headless: Run in headless mode (NOT recommended - will be blocked)
        minimized: Start browser minimized (hidden but not headless)
        batch_size: Number of parallel requests per batch (default 20)
        delay_between_batches: Seconds to wait between batches
        debug_callback: Optional callback for debug logging
        proxy: Optional proxy URL (e.g., "http://user:pass@host:port")

    Yields:
        Result dicts with item_id, store_id, zip_code, product data, mpi data, and success flag
    """
    driver = None
    session_proxy_manager = LocalProxyManager() if (proxy and "@" in proxy) else None
    try:
        logger.info("Starting browser session for %d items (proxy=%s)...", len(item_store_zip_list), "yes" if proxy else "direct")
        driver = _create_browser(
            headless=headless,
            minimized=minimized,
            proxy=proxy,
            proxy_manager=session_proxy_manager,
        )
        driver.set_page_load_timeout(30)

        try:
            driver = _warmup_or_recreate_browser_session(
                driver,
                headless=headless,
                minimized=minimized,
                proxy=proxy,
                proxy_manager=session_proxy_manager,
            )
        except Exception as exc:
            logger.warning(
                "Browser session warmup failed for %d item-store pair(s) via %s: %s",
                len(item_store_zip_list),
                "proxy" if proxy else "direct",
                exc,
            )
            for item_id, store_id, zip_code in item_store_zip_list:
                yield {
                    "item_id": item_id,
                    "store_id": store_id,
                    "zip_code": zip_code,
                    "error": str(exc),
                    "success": False,
                    "proxy": proxy,
                }
            return

        # Process in batches
        total = len(item_store_zip_list)
        num_batches = (total + batch_size - 1) // batch_size

        for batch_idx in range(num_batches):
            start = batch_idx * batch_size
            end = min(start + batch_size, total)
            batch = item_store_zip_list[start:end]

            logger.info("Batch %d/%d: items %d-%d/%d", batch_idx+1, num_batches, start+1, end, total)

            results = None
            batch_error = None
            for attempt in range(2):
                try:
                    results = _make_multi_item_batch_request(driver, batch, debug_callback)
                    batch_error = None
                    break
                except Exception as exc:
                    batch_error = exc
                    if attempt == 1 or not _is_transient_browser_session_error(exc):
                        break
                    logger.warning(
                        "Browser session died during multi-item batch %d/%d for %d item-store pair(s); recreating session and retrying once: %s",
                        batch_idx + 1,
                        num_batches,
                        len(batch),
                        exc,
                    )
                    driver = _recreate_browser_session(
                        driver,
                        headless=headless,
                        minimized=minimized,
                        proxy=proxy,
                        proxy_manager=session_proxy_manager,
                    )

            if batch_error is not None:
                for item_id, store_id, zip_code in batch:
                    yield {
                        "item_id": item_id,
                        "store_id": store_id,
                        "zip_code": zip_code,
                        "error": str(batch_error),
                        "success": False,
                        "proxy": proxy,
                    }
            else:
                for result in results:
                    item_id = result.get("itemId")
                    store_id = result.get("storeId")
                    zip_code = result.get("zipCode")
                    product_result = result.get("product", {})
                    mpi_result = result.get("mpi", {})

                    if product_result.get("ok") and product_result.get("data"):
                        data = product_result["data"]
                        if "data" in data and data["data"].get("product"):
                            # Parse MPI for stock/pricing
                            mpi_parsed = _parse_mpi_result(mpi_result, item_id)

                            yield {
                                "item_id": item_id,
                                "store_id": store_id,
                                "zip_code": zip_code,
                                "product": data["data"]["product"],
                                "mpi": mpi_parsed,
                                "success": True,
                                "proxy": proxy,
                            }
                        else:
                            yield {
                                "item_id": item_id,
                                "store_id": store_id,
                                "zip_code": zip_code,
                                "error": _summarize_graphql_product_failure(data),
                                "success": False,
                                "proxy": proxy,
                            }
                    else:
                        yield {
                            "item_id": item_id,
                            "store_id": store_id,
                            "zip_code": zip_code,
                            "error": product_result.get("error", f"HTTP {product_result.get('status')}"),
                            "success": False,
                            "proxy": proxy,
                        }

            if batch_idx < num_batches - 1:
                time.sleep(delay_between_batches)

    finally:
        if driver:
            _safe_quit_driver(driver)
        if session_proxy_manager:
            session_proxy_manager.cleanup()


def _make_multi_item_batch_request(driver, item_store_zip_list: List[Tuple[str, str, str]], debug_callback=None) -> List[dict]:
    """
    Make combined product+MPI requests for multiple different items at different stores.
    Uses Promise.all to execute all requests concurrently within the browser.
    """
    requests_data = []
    for item_id, store_id, zip_code in item_store_zip_list:
        requests_data.append({
            "itemId": str(item_id),
            "storeId": str(store_id),
            "zipCode": str(zip_code),
            "productPayload": {
                "operationName": "productClientOnlyProduct",
                "variables": _build_product_variables(item_id, store_id, zip_code),
                "query": PRODUCT_QUERY,
            },
            "mpiPayload": {
                "operationName": "mediaPriceInventory",
                "variables": {
                    "excludeInventory": False,
                    "isBrandPricingPolicyCompliant": True,
                    "itemIds": [str(item_id)],
                    "storeId": str(store_id),
                },
                "query": MPI_QUERY,
            },
        })

    js_code = f"""
        const requestsData = {json.dumps(requests_data)};

{_graphql_fetch_js_helpers()}

        const allPromises = requestsData.map(async (req) => {{
            const [productResult, mpiResult] = await Promise.all([
                fetchGraphQL(req.productPayload),
                fetchGraphQL(req.mpiPayload)
            ]);

            return {{
                itemId: req.itemId,
                storeId: req.storeId,
                zipCode: req.zipCode,
                product: productResult,
                mpi: mpiResult
            }};
        }});

        return await Promise.all(allPromises);
    """

    results = _execute_async_browser_script(
        driver,
        js_code,
        request_count=max(1, len(requests_data) * 2),
    )

    if debug_callback:
        success_count = sum(1 for r in results if r.get('product', {}).get('ok'))
        debug_callback(f"[browser-api] MULTI-ITEM BATCH: {success_count}/{len(results)} succeeded")

    return results


def _worker_session(
    worker_id: int,
    item_id: str,
    store_zip_pairs: List[Tuple[str, str]],
    proxy: str,
    headless: bool,
    minimized: bool,
    batch_size: int,
    delay_between_batches: float,
    delay_jitter: float,
    debug_callback,
) -> List[dict]:
    """
    Worker function for multi-browser parallel scanning.
    Each worker runs in its own browser session with its own proxy.
    """
    results = []
    driver = None
    session_proxy_manager = LocalProxyManager() if (proxy and "@" in proxy) else None

    try:
        if debug_callback:
            debug_callback(f"[worker-{worker_id}] Starting browser with proxy={proxy or 'DIRECT'}")

        driver = _create_browser(
            headless=headless,
            minimized=minimized,
            proxy=proxy,
            proxy_manager=session_proxy_manager,
        )
        driver.set_page_load_timeout(30)

        driver = _warmup_or_recreate_browser_session(
            driver,
            headless=headless,
            minimized=minimized,
            proxy=proxy,
            proxy_manager=session_proxy_manager,
        )

        # Process stores in batches
        total = len(store_zip_pairs)
        num_batches = (total + batch_size - 1) // batch_size

        for batch_idx in range(num_batches):
            start = batch_idx * batch_size
            end = min(start + batch_size, total)
            batch = store_zip_pairs[start:end]

            if debug_callback:
                debug_callback(f"[worker-{worker_id}] Batch {batch_idx+1}/{num_batches}: {len(batch)} stores")

            batch_results = None
            batch_error = None
            for attempt in range(2):
                try:
                    batch_results = _make_batch_combined_request(driver, item_id, batch, debug_callback)
                    batch_error = None
                    break
                except Exception as exc:
                    batch_error = exc
                    if attempt == 1 or not _is_transient_browser_session_error(exc):
                        break
                    logger.warning(
                        "Worker %d browser session died during batch %d/%d for %d store(s); recreating session and retrying once: %s",
                        worker_id,
                        batch_idx + 1,
                        num_batches,
                        len(batch),
                        exc,
                    )
                    driver = _recreate_browser_session(
                        driver,
                        headless=headless,
                        minimized=minimized,
                        proxy=proxy,
                        proxy_manager=session_proxy_manager,
                    )

            if batch_error is not None:
                for store_id, zip_code in batch:
                    results.append({
                        "store_id": store_id,
                        "zip_code": zip_code,
                        "error": str(batch_error),
                        "success": False,
                        "proxy": proxy,
                    })
            else:
                for result in batch_results:
                    store_id = result.get("storeId")
                    zip_code = result.get("zipCode")
                    product_result = result.get("product", {})
                    mpi_result = result.get("mpi", {})

                    if product_result.get("ok") and product_result.get("data"):
                        data = product_result["data"]
                        if "data" in data and data["data"].get("product"):
                            mpi_parsed = _parse_mpi_result(mpi_result, item_id)
                            results.append({
                                "store_id": store_id,
                                "zip_code": zip_code,
                                "product": data["data"]["product"],
                                "mpi": mpi_parsed,
                                "success": True,
                                "proxy": proxy,
                            })
                        else:
                            results.append({
                                "store_id": store_id,
                                "zip_code": zip_code,
                                "error": _summarize_graphql_product_failure(data),
                                "success": False,
                                "proxy": proxy,
                            })
                    else:
                        results.append({
                            "store_id": store_id,
                            "zip_code": zip_code,
                            "error": product_result.get("error", "Request failed"),
                            "success": False,
                            "proxy": proxy,
                        })

            # Small delay between batches to reduce rate-limit pressure.
            sleep_for = max(0.0, float(delay_between_batches or 0.0))
            if delay_jitter and delay_jitter > 0:
                sleep_for += random.uniform(0.0, float(delay_jitter))
            if sleep_for > 0:
                time.sleep(sleep_for)

    except Exception as e:
        if debug_callback:
            debug_callback(f"[worker-{worker_id}] Session error: {e}")
        # Mark remaining stores as failed
        for store_id, zip_code in store_zip_pairs:
            if not any(r.get("store_id") == store_id for r in results):
                results.append({
                    "store_id": store_id,
                    "zip_code": zip_code,
                    "error": str(e),
                    "success": False,
                    "proxy": proxy,
                })

    finally:
        if driver:
            _safe_quit_driver(driver)
        if session_proxy_manager:
            session_proxy_manager.cleanup()

    return results


def fetch_products_multi_browser(
    item_id: str,
    store_zip_pairs: List[Tuple[str, str]],
    proxies: List[str] = None,
    num_browsers: int = 4,
    headless: bool = False,
    minimized: bool = True,
    batch_size: int = 20,
    delay_between_batches: float = 0.3,
    delay_jitter: float = 0.0,
    debug_callback=None,
) -> Generator[dict, None, None]:
    """
    Fetch products using multiple parallel browser sessions for higher throughput.

    Each browser gets its own proxy and processes a subset of stores.

    Args:
        item_id: The item ID to query
        store_zip_pairs: List of (store_id, zip_code) tuples
        proxies: List of proxy URLs (randomized assignment per run; reused randomly if fewer than workers)
        num_browsers: Number of parallel browser sessions (default 4)
        headless: Run in headless mode (NOT recommended)
        minimized: Start browsers minimized
        batch_size: Requests per batch within each browser
        delay_between_batches: Delay between batches per browser worker
        delay_jitter: Extra random 0..jitter seconds added to each delay
        debug_callback: Optional callback for debug logging

    Yields:
        Result dicts with store_id, zip_code, product data, mpi data
    """
    if not proxies:
        proxies = [None]  # Direct connection

    # Limit browsers to available proxies if not enough
    actual_browsers = min(num_browsers, len(store_zip_pairs))
    if proxies[0] is not None:
        actual_browsers = min(actual_browsers, len(proxies))

    logger.info("Starting %d parallel browser sessions...", actual_browsers)

    # Distribute stores across workers
    stores_per_worker = []
    for i in range(actual_browsers):
        worker_stores = store_zip_pairs[i::actual_browsers]
        if worker_stores:
            stores_per_worker.append(worker_stores)

    # Assign proxies to workers (randomized each run).
    worker_count = len(stores_per_worker)
    shuffled = list(proxies or [None])
    random.shuffle(shuffled)
    if len(shuffled) >= worker_count:
        worker_proxies = shuffled[:worker_count]
    else:
        worker_proxies = list(shuffled)
        for _ in range(worker_count - len(shuffled)):
            worker_proxies.append(random.choice(shuffled))

    # Run workers in parallel
    all_results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(stores_per_worker)) as executor:
        futures = []
        for worker_id, (worker_stores, proxy) in enumerate(zip(stores_per_worker, worker_proxies)):
            future = executor.submit(
                _worker_session,
                worker_id,
                item_id,
                worker_stores,
                proxy,
                headless,
                minimized,
                batch_size,
                delay_between_batches,
                delay_jitter,
                debug_callback,
            )
            futures.append(future)

        # Collect results as they complete
        for future in concurrent.futures.as_completed(futures):
            try:
                worker_results = future.result()
                all_results.extend(worker_results)
            except Exception as e:
                if debug_callback:
                    debug_callback(f"[browser-api] Worker failed: {e}")

    # Yield all results
    for result in all_results:
        yield result


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Fetch HD product via browser")
    parser.add_argument("--item", required=True, help="Item ID")
    parser.add_argument("--store", help="Single store ID")
    parser.add_argument("--zip", help="Zip code for single store")
    parser.add_argument("--state", help="Scan all stores in state (requires stores file)")
    parser.add_argument("--stores-file", help="Path to stores_by_state.json")
    parser.add_argument("--no-headless", action="store_true", help="Show browser (default is minimized)")
    parser.add_argument("--no-minimize", action="store_true", help="Don't minimize window")
    parser.add_argument("--multi", type=int, default=1, help="Number of parallel browsers")
    parser.add_argument("--proxies-file", help="File with proxy list")
    parser.add_argument("--debug", action="store_true", help="Enable debug logging")
    args = parser.parse_args()

    def debug_log(msg):
        if args.debug:
            logger.debug(msg)

    # Load proxies if provided
    proxies = None
    if args.proxies_file:
        try:
            with open(args.proxies_file) as f:
                proxies = [line.strip() for line in f if line.strip() and not line.startswith("#")]
            logger.info("Loaded %d proxies", len(proxies))
        except Exception as e:
            logger.error("Failed to load proxies: %s", e)

    # Build store list
    store_zip_pairs = []
    if args.store and args.zip:
        store_zip_pairs = [(args.store, args.zip)]
    elif args.state and args.stores_file:
        import json as json_mod
        with open(args.stores_file) as f:
            stores_data = json_mod.load(f)
        state_stores = stores_data.get(args.state.upper(), [])
        store_zip_pairs = [(str(s["storeId"]), str(s["zipCode"])) for s in state_stores]
        logger.info("Scanning %d stores in %s", len(store_zip_pairs), args.state.upper())
    else:
        logger.error("Provide --store and --zip, or --state and --stores-file")
        sys.exit(1)

    # Fetch products
    if args.multi > 1 and len(store_zip_pairs) > 1:
        results = fetch_products_multi_browser(
            args.item,
            store_zip_pairs,
            proxies=proxies,
            num_browsers=args.multi,
            headless=False,
            minimized=not args.no_minimize,
            debug_callback=debug_log if args.debug else None,
        )
    else:
        results = fetch_products_batch(
            args.item,
            store_zip_pairs,
            headless=False,
            minimized=not args.no_minimize,
            debug_callback=debug_log if args.debug else None,
        )

    success_count = 0
    for result in results:
        if result.get("success"):
            success_count += 1
            product = result.get("product", {})
            mpi = result.get("mpi", {})
            print(json.dumps({
                "store_id": result["store_id"],
                "zip_code": result["zip_code"],
                "itemId": product.get("itemId"),
                "brandName": product.get("identifiers", {}).get("brandName"),
                "productLabel": product.get("identifiers", {}).get("productLabel"),
                "stock": mpi.get("stock"),
                "value": mpi.get("value"),
            }))
        else:
            logger.warning("FAILED: store=%s error=%s", result['store_id'], result.get('error'))

    logger.info("Success: %d/%d", success_count, len(store_zip_pairs))
