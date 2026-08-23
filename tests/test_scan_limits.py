"""Rate limits on the commands that start a scan.

The scheduler's SCAN_MAX_JOBS_PER_USER caps concurrency, not rate: four jobs
at a time, repeated forever, is unlimited. These tests pin the behaviour that
actually stops spam, including the parts that are easy to get subtly wrong --
a rejected attempt must not push the window forward, and the window must slide
rather than reset on a fixed boundary.
"""

import sqlite3

import pytest

from scan_limits import DAY, HOUR, ActionLimits, ScanRateLimiter


@pytest.fixture
def limiter(tmp_path):
    db = tmp_path / "limits.db"

    def connect():
        return sqlite3.connect(db)

    return ScanRateLimiter(
        connect,
        {"checkstock": ActionLimits(cooldown_secs=10, per_hour=5, per_day=8)},
    )


def test_first_scan_is_allowed(limiter):
    assert limiter.claim("u1", "checkstock", now=1000.0) is None


def test_cooldown_blocks_the_double_click(limiter):
    limiter.claim("u1", "checkstock", now=1000.0)

    hit = limiter.claim("u1", "checkstock", now=1003.0)
    assert hit is not None
    assert hit.rule == "cooldown"
    assert hit.retry_after == 7
    assert "7s" in hit.message


def test_cooldown_expires(limiter):
    limiter.claim("u1", "checkstock", now=1000.0)
    assert limiter.claim("u1", "checkstock", now=1010.0) is None


def test_hourly_cap_applies(limiter):
    now = 1000.0
    for i in range(5):
        assert limiter.claim("u1", "checkstock", now=now + i * 20) is None

    hit = limiter.claim("u1", "checkstock", now=now + 200)
    assert hit is not None
    assert hit.rule == "hourly"
    assert hit.limit == 5


def test_hourly_window_slides_it_does_not_reset(limiter):
    """The sixth scan becomes available when the first ages out, not on the hour."""
    now = 1000.0
    for i in range(5):
        limiter.claim("u1", "checkstock", now=now + i * 20)

    # One second before the first event leaves the window.
    assert limiter.claim("u1", "checkstock", now=now + HOUR - 1) is not None
    # And one second after.
    assert limiter.claim("u1", "checkstock", now=now + HOUR + 1) is None


def test_daily_cap_applies_under_the_hourly_bar(limiter):
    """A slow grind that never trips the hourly limit still hits the daily one."""
    now = 1000.0
    # 15 minutes apart is 4 an hour, under the hourly cap of 5 -- exactly the
    # pattern the hourly rule alone would let run all day.
    for i in range(8):
        assert limiter.claim("u1", "checkstock", now=now + i * 900) is None

    hit = limiter.claim("u1", "checkstock", now=now + 8 * 900)
    assert hit is not None
    assert hit.rule == "daily"
    assert hit.limit == 8


def test_rejected_attempts_do_not_extend_the_window(limiter):
    """Being refused must not push the cooldown out.

    If a refusal were recorded, someone clicking impatiently would keep
    resetting their own cooldown and never get back in -- punishing impatience
    rather than volume.
    """
    limiter.claim("u1", "checkstock", now=1000.0)
    for t in (1002.0, 1004.0, 1006.0, 1008.0):
        assert limiter.claim("u1", "checkstock", now=t) is not None

    assert limiter.claim("u1", "checkstock", now=1010.0) is None


def test_limits_are_per_user(limiter):
    limiter.claim("u1", "checkstock", now=1000.0)
    assert limiter.claim("u2", "checkstock", now=1000.0) is None


def test_limits_are_per_action(limiter):
    limiter.claim("u1", "checkstock", now=1000.0)
    assert limiter.claim("u1", "watch", now=1000.0) is None


def test_check_does_not_consume(limiter):
    for _ in range(20):
        assert limiter.check("u1", "checkstock", now=1000.0) is None
    assert limiter.claim("u1", "checkstock", now=1000.0) is None


def test_events_survive_a_restart(tmp_path):
    """A redeploy must not hand everyone a fresh allowance.

    The bot is restarted often; an in-memory ledger would be close to no limit.
    """
    db = tmp_path / "limits.db"
    limits = {"checkstock": ActionLimits(cooldown_secs=10, per_hour=5, per_day=8)}

    first = ScanRateLimiter(lambda: sqlite3.connect(db), limits)
    first.claim("u1", "checkstock", now=1000.0)

    second = ScanRateLimiter(lambda: sqlite3.connect(db), limits)
    hit = second.claim("u1", "checkstock", now=1003.0)
    assert hit is not None and hit.rule == "cooldown"


def test_old_events_are_pruned(limiter, tmp_path):
    limiter.claim("u1", "checkstock", now=1000.0)
    limiter.claim("u1", "checkstock", now=1000.0 + DAY + 60)

    conn = sqlite3.connect(tmp_path / "limits.db")
    try:
        remaining = conn.execute("SELECT COUNT(*) FROM scan_rate_events").fetchone()[0]
    finally:
        conn.close()
    assert remaining == 1, "events older than a day cannot affect a verdict"


def test_usage_reports_hour_and_day(limiter):
    limiter.claim("u1", "checkstock", now=1000.0)
    limiter.claim("u1", "checkstock", now=1000.0 + 2 * HOUR)

    per_hour, per_day = limiter.usage("u1", "checkstock", now=1000.0 + 2 * HOUR)
    assert (per_hour, per_day) == (1, 2)


def test_retry_after_is_never_zero(limiter):
    """A 'try again in 0s' message helps nobody."""
    limiter.claim("u1", "checkstock", now=1000.0)
    hit = limiter.claim("u1", "checkstock", now=1009.6)
    assert hit is not None
    assert hit.retry_after >= 1
    assert hit.message.endswith("in 1s.")
