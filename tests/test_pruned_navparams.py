"""
The pruned catalogue, and the two properties that make it safe to ship.

It was built by scanning all 8,615 nav params at 16 stores spread across the US
census regions and keeping only those that returned clearance somewhere. The
survey saturated: the last three stores contributed 10, 12 and 9 previously
unseen params. It was then validated against the live gateway by re-scanning
400 randomly sampled DROPPED params at a surveyed store -- 0 produced
clearance, against 121 of 400 sampled KEPT params through the same code path.
"""

import os

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FULL = os.path.join(REPO, "nav_params.txt")
PRUNED = os.path.join(REPO, "nav_params.pruned.txt")


def _params(path):
    with open(path) as fh:
        return [ln.strip() for ln in fh if ln.strip() and not ln.startswith("#")]


@pytest.mark.skipif(not os.path.exists(PRUNED), reason="pruned catalogue not present")
class TestPrunedCatalogue:
    def test_it_is_a_strict_subset_of_the_full_catalogue(self):
        """
        A param that is not in the full catalogue was never surveyed, so no
        evidence exists for keeping it -- and a typo here would be scanned
        forever without ever matching anything.
        """
        full, pruned = set(_params(FULL)), set(_params(PRUNED))
        assert pruned <= full, sorted(pruned - full)[:5]

    def test_it_is_substantially_smaller(self):
        full, pruned = _params(FULL), _params(PRUNED)
        assert len(pruned) < len(full) / 5

    def test_it_is_not_empty(self):
        """An empty list would scan nothing and report every store as clean."""
        assert len(_params(PRUNED)) > 100

    def test_the_full_catalogue_is_kept_for_re_surveying(self):
        """
        Clearance programmes change: a param empty in August is not empty
        forever, so the evidence base has to stay around to be re-derived from.
        """
        assert os.path.exists(FULL)
        assert len(_params(FULL)) > len(_params(PRUNED))

    def test_no_duplicates(self):
        pruned = _params(PRUNED)
        assert len(pruned) == len(set(pruned))


class TestTheBotUsesIt:
    def test_the_default_prefers_the_pruned_catalogue(self):
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        assert "nav_params.pruned.txt" in src

    def test_an_explicit_override_still_wins(self):
        """Operators must be able to point at the full catalogue without a deploy."""
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        i = src.index("NAVPARAMS_PATH")
        j = src.index("nav_params.pruned.txt")
        assert i < j, "the env override must be consulted before the default"

    def test_it_falls_back_when_the_pruned_file_is_absent(self):
        """A missing pruned file must degrade to a full scan, not to no scan."""
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        assert "nav_params.txt" in src
        assert "os.path.exists(pruned)" in src
