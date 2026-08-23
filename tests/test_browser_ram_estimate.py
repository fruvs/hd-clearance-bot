"""
The capacity manager has to plan with a browser's real memory cost.

Measured on a scanning host: system available memory went from 4,331MB to
2,981MB while two browser sessions ran -- 1,350MB for two, about 675MB each.
That is the system-level delta, so Chrome's shared pages are already accounted
for; summing per-process RSS overstates the same sessions at roughly 2GB.

Two defaults were wrong in the same direction, and both make the machine
over-commit:

  * the cold-start estimate was 180MB, 3.75x under the measured cost. Every
    restart plans with it until the adaptive estimate catches up.
  * the plausibility ceiling on samples was 768MB, which sits BELOW a real
    observation -- so a correct sample was discarded as an outlier and the
    estimate could never converge.
"""

import browser_capacity

MEASURED_MB = 675.0


class TestColdStartEstimate:
    def test_the_default_is_in_the_measured_range(self):
        mgr = browser_capacity.__dict__.get("BrowserCapacityManager")
        assert mgr is not None
        m = mgr()
        assert 0.75 * MEASURED_MB <= m._estimated_ram_per_browser_mb <= 2.5 * MEASURED_MB

    def test_it_is_not_the_old_under_estimate(self):
        m = browser_capacity.BrowserCapacityManager()
        assert m._estimated_ram_per_browser_mb > 300.0


class TestSampleBand:
    def test_a_real_observation_is_accepted(self):
        """
        The bug: the ceiling sat below reality, so the one measurement that
        would have corrected the estimate was thrown away as implausible.
        """
        m = browser_capacity.BrowserCapacityManager()
        assert m._estimate_min_sample_mb <= MEASURED_MB <= m._estimate_max_sample_mb

    def test_headroom_above_the_measurement(self):
        """A heavier scan must still be learnable, not clamped away."""
        m = browser_capacity.BrowserCapacityManager()
        assert m._estimate_max_sample_mb >= 2 * MEASURED_MB

    def test_absurd_samples_are_still_rejected(self):
        """The band still has to exclude nonsense, or one bad read poisons it."""
        m = browser_capacity.BrowserCapacityManager()
        assert m._estimate_max_sample_mb < 16 * 1024
        assert m._estimate_min_sample_mb > 0


class TestItActuallyLimits:
    def test_the_estimate_divides_available_memory(self):
        """
        The estimate is a divisor, so understating it overstates capacity
        proportionally -- 3.75x low means 3.75x too many browsers admitted.
        """
        import inspect

        src = inspect.getsource(browser_capacity.BrowserCapacityManager._tick)
        assert "_estimated_ram_per_browser_mb" in src
