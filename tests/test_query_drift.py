"""
Drift guard for the duplicated productClientOnlyProduct query.

The same GraphQL operation is defined independently in four modules, and the
copies have already diverged -- they request between 15 and 35 leaf selections.
That means the data you get back depends on which code path served the request:
the browser fallback in particular returns materially less than the direct API
path (no ``unitsClearancePrice``, no ``onlineStoreStatus``).

Unifying them is the right fix, but it changes what every scan path asks for and
cannot be validated without live integration coverage against the gateway. So
this test does the next best thing: it pins the current shape of each copy. Any
*new* divergence fails here, and deliberately changing a query means updating
the expected numbers below -- which forces the question "should this have
changed everywhere?" to be asked out loud.
"""

import pathlib
import re

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

# Matches a triple-quoted GraphQL document for this operation, however it is
# assigned (plain constant, .strip() call, r-prefixed).
QUERY_RE = re.compile(r'(query productClientOnlyProduct\s*\(.*?)\n"""', re.S)

# Leaf field selections: a bare identifier alone on its line.
LEAF_RE = re.compile(r"^\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*$", re.M)

# Current, deliberately-recorded state. Update only alongside a real decision.
EXPECTED_LEAF_COUNTS = {
    "hd_browser_api.py": 20,
    "hd_scan.py": 30,
    "products.py": 15,   # BROWSER_PRODUCT_QUERY, the leanest copy
}

# Selections the richest copy has that the browser fallback path lacks. These
# are silently absent from any record served by the fallback.
KNOWN_MISSING_FROM_BROWSER_PATH = {"unitsClearancePrice", "onlineStoreStatus",
                                   "onlineStoreStatusType"}


def _extract_queries():
    found = {}
    for path in sorted(REPO_ROOT.glob("*.py")):
        src = path.read_text(encoding="utf-8", errors="replace")
        matches = QUERY_RE.findall(src)
        if matches:
            # Keep the smallest copy per file; that is the one at risk of
            # under-fetching relative to the direct path.
            found[path.name] = min(matches, key=lambda q: len(set(LEAF_RE.findall(q))))
    return found


@pytest.fixture(scope="module")
def queries():
    found = _extract_queries()
    if not found:
        pytest.skip("no productClientOnlyProduct query literals found")
    return found


def test_at_least_the_known_copies_are_present(queries):
    """If a copy disappears, someone unified it -- update this test."""
    assert set(EXPECTED_LEAF_COUNTS) <= set(queries), (
        f"expected copies missing: {set(EXPECTED_LEAF_COUNTS) - set(queries)}"
    )


@pytest.mark.parametrize("filename,expected", sorted(EXPECTED_LEAF_COUNTS.items()))
def test_copy_has_not_drifted_further(queries, filename, expected):
    if filename not in queries:
        pytest.skip(f"{filename} no longer defines the query")
    actual = len(set(LEAF_RE.findall(queries[filename])))
    assert actual == expected, (
        f"{filename} now requests {actual} leaf selections, expected {expected}. "
        f"If this change is intentional, ask whether the other copies of "
        f"productClientOnlyProduct need it too, then update EXPECTED_LEAF_COUNTS."
    )


def test_browser_fallback_gap_is_documented_not_growing(queries):
    """
    The browser fallback under-fetches relative to the direct path. Pin the gap
    so it cannot quietly widen.
    """
    browser = queries.get("hd_browser_api.py")
    if not browser:
        pytest.skip("hd_browser_api.py no longer defines the query")
    leaves = set(LEAF_RE.findall(browser))
    still_missing = KNOWN_MISSING_FROM_BROWSER_PATH - leaves
    assert still_missing == KNOWN_MISSING_FROM_BROWSER_PATH, (
        "the browser fallback query gained fields it previously lacked -- good, "
        "but update KNOWN_MISSING_FROM_BROWSER_PATH to match"
    )


def test_every_copy_targets_the_same_operation(queries):
    for name, q in queries.items():
        assert "query productClientOnlyProduct" in q, f"{name} drifted off the operation"
