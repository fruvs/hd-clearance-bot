"""The check-stock button must tell a block apart from an empty shelf.

Home Depot answers a request it does not like with HTTP 206 and a body of
``{"error":[{"message":"Generic errors"}]}``. The scanner writes no rows for
such a store, exactly as it writes no rows for a store that genuinely does not
stock the item -- so the button reported "No data found for that item in your
nearby stores" for both. From a burnt IP that was 55 of 60 runs: the user was
told nothing was on clearance when nothing had actually been looked at.

The API pass records unanswered stores in its summary, so the two cases are
distinguishable, and the browser transport still gets through where the plain
API does not.
"""

import asyncio
import json

import pytest

import bot


@pytest.fixture
def scan_recorder(monkeypatch, tmp_path):
    """Capture scanner invocations and let each test script their output."""
    calls = []
    plan = {}

    async def fake_run_scanner(cmd, **kwargs):
        calls.append(cmd)
        args = dict(zip(cmd, cmd[1:]))
        out = args.get("--out")
        summary = args.get("--summary-out")
        failed_out = args.get("--failed-pairs-out")
        is_browser = "--browser" in cmd

        step = plan["browser"] if is_browser else plan["api"]
        with open(out, "w", encoding="utf-8") as f:
            for row in step["rows"]:
                f.write(json.dumps(row) + "\n")
        if summary:
            with open(summary, "w", encoding="utf-8") as f:
                json.dump({"failedPairs": step["failed"]}, f)
        if failed_out:
            with open(failed_out, "w", encoding="utf-8") as f:
                json.dump({"failed_pairs": step.get("failed_pairs", [])}, f)
        return "", ""

    monkeypatch.setattr(bot, "run_scanner", fake_run_scanner)
    monkeypatch.setattr(
        bot,
        "make_runtime_file_path",
        lambda *, prefix, suffix, namespace: str(tmp_path / f"{prefix}{suffix}"),
    )
    return calls, plan


def _row(store_id):
    return {"storeId": store_id, "itemId": "316369750", "value": "14.97"}


async def _scan(store_ids=("1239", "1254")):
    return await bot._scan_item_across_stores(
        sku="316369750",
        store_ids=list(store_ids),
        store_meta={
            "1239": {"address": {"postalCode": "12304"}},
            "1254": {"address": {"postalCode": "13413-1234"}},
        },
        fallback_zip="13413",
        user_id="42",
        unique_id="abc",
        temp_outputs=[],
    )


def test_all_stores_answered_needs_no_browser(scan_recorder):
    calls, plan = scan_recorder
    plan["api"] = {"rows": [_row("1239"), _row("1254")], "failed": 0}

    results, all_blocked = asyncio.run(_scan())

    assert [sid for sid, _ in results] == ["1239", "1254"]
    assert all_blocked is False
    assert len(calls) == 1, "a clean API pass must not pay for a browser"


def test_blocked_stores_are_retried_through_the_browser(scan_recorder):
    calls, plan = scan_recorder
    plan["api"] = {
        "rows": [],
        "failed": 2,
        "failed_pairs": [
            {"storeId": "1239", "zipCode": "12304"},
            {"storeId": "1254", "zipCode": "13413"},
        ],
    }
    plan["browser"] = {"rows": [_row("1239"), _row("1254")], "failed": 0}

    results, all_blocked = asyncio.run(_scan())

    assert [sid for sid, _ in results] == ["1239", "1254"]
    assert all_blocked is False
    assert len(calls) == 2 and "--browser" in calls[1]


def test_block_is_not_reported_as_an_empty_shelf(scan_recorder):
    """Nothing resolved and the pairs were refused -> say we were blocked."""
    calls, plan = scan_recorder
    plan["api"] = {"rows": [], "failed": 2, "failed_pairs": [{"storeId": "1239", "zipCode": "12304"}]}
    plan["browser"] = {"rows": [], "failed": 2}

    results, all_blocked = asyncio.run(_scan())

    assert results == []
    assert all_blocked is True


def test_genuinely_absent_item_is_not_called_a_block(scan_recorder):
    """Every store answered and none had the item: that is a real empty result."""
    calls, plan = scan_recorder
    plan["api"] = {"rows": [], "failed": 0}

    results, all_blocked = asyncio.run(_scan())

    assert results == []
    assert all_blocked is False
    assert len(calls) == 1


def test_one_run_covers_every_store(scan_recorder):
    """Eight stores must cost one scan, not eight.

    The per-store subprocess this replaced launched a browser each, and a
    browser session measured ~675MB.
    """
    calls, plan = scan_recorder
    ids = [str(1200 + i) for i in range(8)]
    plan["api"] = {"rows": [_row(i) for i in ids], "failed": 0}

    results, _ = asyncio.run(bot._scan_item_across_stores(
        sku="316369750",
        store_ids=ids,
        store_meta={},
        fallback_zip="13413",
        user_id="42",
        unique_id="abc",
        temp_outputs=[],
    ))

    assert len(results) == 8
    assert len(calls) == 1


def test_store_zip_prefers_the_store_and_trims_plus_four():
    meta = {
        "1239": {"address": {"postalCode": "12304"}},
        "1254": {"address": {"postalCode": "13413-1234"}},
        "9999": {"address": {}},
    }
    assert bot._store_zip(meta, "1239", "00000") == "12304"
    assert bot._store_zip(meta, "1254", "00000") == "13413"
    assert bot._store_zip(meta, "9999", "13413") == "13413"
    assert bot._store_zip(meta, "missing", "13413") == "13413"
