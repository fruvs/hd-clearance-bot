"""Every path that starts a scan must take a slot off the user's allowance.

Written as source analysis rather than behaviour because the thing worth
guarding is coverage: it is easy to add a new command that scans and forget the
limit, and nothing at runtime would complain. The scheduler's concurrency cap
would not catch it either -- four jobs at a time, forever, is still unlimited.
"""

import ast
import pathlib

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BOT_SRC = (REPO_ROOT / "bot.py").read_text(encoding="utf-8")
BOT_TREE = ast.parse(BOT_SRC)

# The user-facing entry points that kick off a store scan, and the allowance
# each draws from.
SCAN_ENTRY_POINTS = {
    "checkstock": "checkstock",                    # /checkstock
    "watch": "watch",                              # /watch
    "_route_component_interactions": None,         # both buttons
}


def _function_named(name):
    for node in ast.walk(BOT_TREE):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
            return node
    return None


@pytest.mark.parametrize("func_name", sorted(SCAN_ENTRY_POINTS))
def test_scan_entry_point_claims_a_slot(func_name):
    node = _function_named(func_name)
    assert node is not None, f"{func_name} no longer exists in bot.py"

    claims = [
        n
        for n in ast.walk(node)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Name)
        and n.func.id == "_claim_scan_slot"
    ]
    assert claims, f"{func_name} starts a scan without calling _claim_scan_slot"


def test_both_buttons_are_limited():
    """The router handles two custom_id prefixes; both cost a scan."""
    node = _function_named("_route_component_interactions")
    body = ast.get_source_segment(BOT_SRC, node) or ""

    for prefix, action in (("checkstock:", "checkstock"), ("monitor:", "watch")):
        assert prefix in body, f"router no longer handles {prefix}"
        assert f'"{action}"' in body, f"{prefix} branch does not name the {action} limit"
    # Two claims, one per branch.
    claims = [
        n
        for n in ast.walk(node)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Name)
        and n.func.id == "_claim_scan_slot"
    ]
    assert len(claims) == 2, (
        "expected one _claim_scan_slot per button branch, found %d" % len(claims)
    )


def test_claim_is_charged_before_the_scan_starts():
    """A refusal must stop the work, not run alongside it.

    _claim_scan_slot returning False means it has already replied to the user;
    the caller has to return rather than carry on and scan anyway.
    """
    for func_name in SCAN_ENTRY_POINTS:
        node = _function_named(func_name)
        guarded = [
            n
            for n in ast.walk(node)
            if isinstance(n, ast.If)
            and isinstance(n.test, ast.UnaryOp)
            and isinstance(n.test.op, ast.Not)
            and isinstance(n.test.operand, ast.Await)
            and isinstance(n.test.operand.value, ast.Call)
            and isinstance(n.test.operand.value.func, ast.Name)
            and n.test.operand.value.func.id == "_claim_scan_slot"
            and any(isinstance(s, ast.Return) for s in n.body)
        ]
        assert guarded, (
            "%s must use `if not await _claim_scan_slot(...): return` so a "
            "refused scan actually stops" % func_name
        )


def test_exemptions_match_the_existing_quota_system():
    """One answer to "who is exempt", not two that can drift apart."""
    node = _function_named("_scan_limits_exempt")
    assert node is not None
    body = ast.get_source_segment(BOT_SRC, node) or ""
    assert "runtime_infinite_scans_enabled" in body
    assert "is_admin_user" in body
    assert "unlimited" in body


@pytest.mark.parametrize("func_name", sorted(SCAN_ENTRY_POINTS))
def test_scan_entry_point_is_access_gated(func_name):
    """
    A slot is not a permission. Every scan entry point also needs a tier check.

    /checkstock was the one command that scanned without ``@require_access``,
    and both DM buttons reached the same pipelines through the router, which
    decorators cannot cover. The rate limit bounded how fast someone with no
    role could scan; it never stopped them.
    """
    node = _function_named(func_name)
    assert node is not None, f"{func_name} no longer exists in bot.py"

    decorated = any(
        isinstance(d, ast.Name) and d.id == "require_access"
        for d in node.decorator_list
    )
    called = any(
        isinstance(n, ast.Call)
        and isinstance(n.func, ast.Name)
        and n.func.id == "_has_access"
        for n in ast.walk(node)
    )
    assert decorated or called, (
        f"{func_name} starts a scan without a tier check -- it needs either the "
        "@require_access decorator or an await _has_access(...) call"
    )


def test_both_buttons_are_access_gated():
    """One gate on the router is not two gates; each branch needs its own."""
    node = _function_named("_route_component_interactions")
    body = ast.get_source_segment(BOT_SRC, node) or ""
    checks = body.count("_has_access(")
    assert checks >= 2, (
        f"the router calls _has_access {checks} time(s); the checkstock: and "
        "monitor: branches each need one"
    )
