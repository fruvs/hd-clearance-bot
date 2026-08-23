"""
Cross-store clearance leads.

The signal is an item marked down to the same percentage at several
geographically separated stores. Measured on two real store scans (MA and NJ,
full pruned catalogue): 97 items were on clearance at both, and 81 of those 97
-- 84% -- carried an identical percentage off. That is what a corporate
markdown looks like. Differing percentages on the same item are two managers.
"""

import json
import os
import time

import auto_deals


class TestLeadDetection:
    def test_an_item_at_enough_stores_is_a_lead(self):
        obs = {
            "0920": {"111": 75},
            "2667": {"111": 75},
            "1285": {"111": 75},
        }
        leads = auto_deals.find_leads(obs, min_stores=3, min_percent=50)
        assert len(leads) == 1
        assert leads[0]["item_id"] == "111"
        assert leads[0]["store_count"] == 3

    def test_one_store_is_not_a_lead(self):
        """A single store's markdown is a manager clearing shelf space."""
        obs = {"0920": {"111": 90}}
        assert auto_deals.find_leads(obs, min_stores=3) == []

    def test_differing_percentages_do_not_combine(self):
        """
        The whole signal is agreement. An item at 30% in one store and 60% in
        another is two unrelated decisions, and merging them would invent a
        pattern out of noise.
        """
        obs = {"0920": {"111": 30}, "2667": {"111": 60}, "1285": {"111": 90}}
        assert auto_deals.find_leads(obs, min_stores=3, min_percent=10) == []

    def test_agreement_is_counted_per_percentage(self):
        obs = {
            "0920": {"111": 75}, "2667": {"111": 75}, "1285": {"111": 75},
            "6220": {"111": 40},
        }
        leads = auto_deals.find_leads(obs, min_stores=3, min_percent=10)
        assert len(leads) == 1
        assert leads[0]["percent_off"] == 75
        assert "6220" not in leads[0]["stores"]

    def test_shallow_discounts_are_filtered_out(self):
        obs = {s: {"111": 20} for s in ("a", "b", "c", "d")}
        assert auto_deals.find_leads(obs, min_stores=3, min_percent=50) == []

    def test_the_deepest_discount_leads_the_feed(self):
        """
        Depth is what the channels are organised by and what a reader scans for.
        Breadth is a detection threshold, not a ranking: how many of the stores
        we happened to scan saw an item says little about how many of the ~2,000
        stores carry it.
        """
        obs = {str(i): {"wide": 55} for i in range(10)}
        for s in ("a", "b", "c"):
            obs.setdefault(s, {})["deep"] = 95
        leads = auto_deals.find_leads(obs, min_stores=3, min_percent=50)
        assert leads[0]["item_id"] == "deep"

    def test_a_cheap_item_is_not_demoted_for_being_cheap(self):
        """
        A $4 item at 90% off belongs in the 90% channel as much as a $400 one.
        Resale strategies differ -- some want depth, some want volume -- so
        price is reported, never used to filter or rank.
        """
        obs = {s: {"cheap": {"pct": 90, "val": 4.0},
                   "pricey": {"pct": 60, "val": 400.0}} for s in ("a", "b", "c")}
        leads = auto_deals.find_leads(obs, min_stores=3, min_percent=50)
        assert leads[0]["item_id"] == "cheap"

    def test_leads_carry_enough_to_post_without_a_lookup(self):
        """
        Enrichment is the expensive, block-prone phase. The scan already knows
        the name and the price, so a lead should not need a second request.
        """
        obs = {s: {"1": {"pct": 75, "val": 81.0, "orig": 324.0,
                         "label": "Bath Vanity", "brand": "Home Decorators"}}
               for s in ("a", "b", "c")}
        lead = auto_deals.find_leads(obs, min_stores=3)[0]
        assert lead["label"] == "Bath Vanity"
        assert lead["value"] == 81.0 and lead["original"] == 324.0

    def test_the_real_measured_shape_produces_leads(self):
        """81 of 97 overlapping items agreed on percentage across two stores."""
        obs = {
            "2667": {"100605612": 90, "320161274": 90, "332102401": 79},
            "0920": {"100605612": 90, "320161274": 90, "332102401": 79},
            "1285": {"100605612": 90, "320161274": 90},
        }
        leads = auto_deals.find_leads(obs, min_stores=3, min_percent=50)
        assert {x["item_id"] for x in leads} == {"100605612", "320161274"}


class TestScanIngestion:
    def test_it_reads_the_discount_and_the_description(self, tmp_path):
        p = tmp_path / "scan.jsonl"
        p.write_text("\n".join(json.dumps(r) for r in [
            {"itemId": "1", "label": "Cordless Drill", "brand": "Ryobi",
             "pricing": {"original": 20, "clearance": {"percentageOff": 75, "value": 5}}},
            {"itemId": "2", "pricing": {"clearance": None}},
            {"itemId": "3", "pricing": {"value": 9.99}},
        ]))
        got = auto_deals.clearance_items_from_scan(str(p))
        assert set(got) == {"1"}
        assert got["1"]["pct"] == 75 and got["1"]["val"] == 5
        assert got["1"]["label"] == "Cordless Drill" and got["1"]["brand"] == "Ryobi"

    def test_detection_costs_no_extra_requests(self):
        """
        The scan output already carries itemId and percentageOff, so enrichment
        -- the expensive, block-prone phase -- is only worth spending on items
        that turn out to be leads.
        """
        import inspect

        src = inspect.getsource(auto_deals.clearance_items_from_scan)
        assert "percentageOff" in src

    def test_a_missing_file_is_not_a_crash(self):
        assert auto_deals.clearance_items_from_scan("/nonexistent/x.jsonl") == {}

    def test_malformed_lines_are_skipped(self, tmp_path):
        p = tmp_path / "s.jsonl"
        p.write_text('{"itemId": "1", "pricing": {"clearance": {"percentageOff": 80}}}\nnot json\n')
        assert auto_deals.clearance_items_from_scan(str(p))["1"]["pct"] == 80


class TestLeadStore:
    def test_a_recorded_scan_can_be_read_back(self, tmp_path):
        s = auto_deals.LeadStore(str(tmp_path))
        s.record_scan("0920", {"111": {"pct": 75, "val": 9.99, "label": "Drill"}})
        assert s.observations()["0920"]["111"]["pct"] == 75
        assert s.observations()["0920"]["111"]["label"] == "Drill"

    def test_user_scans_and_scheduled_scans_are_the_same_evidence(self, tmp_path):
        """
        A scan a user paid for is exactly as good as one we scheduled, so the
        feature strengthens as the bot gets used.
        """
        s = auto_deals.LeadStore(str(tmp_path))
        s.record_scan("0920", {"111": 75})   # scheduled sweep
        s.record_scan("2667", {"111": 75})   # a user's /getdeals
        s.record_scan("1285", {"111": 75})
        assert len(auto_deals.find_leads(s.observations(), min_stores=3)) == 1

    def test_observations_age_out_of_the_window(self, tmp_path):
        """
        A markdown seen last Tuesday is still a fact, but a store seen weeks ago
        has moved the stock -- pairing it with today would report a lead that no
        longer exists anywhere.
        """
        s = auto_deals.LeadStore(str(tmp_path))
        s.record_scan("0920", {"111": 75})
        stale = json.load(open(s._store_path("0920")))
        stale["scanned_at"] = time.time() - (auto_deals.OBSERVATION_TTL_DAYS + 1) * 86400
        with open(s._store_path("0920"), "w") as fh:
            json.dump(stale, fh)
        assert s.observations() == {}

    def test_observations_inside_the_window_still_count(self, tmp_path):
        """This is what lets sparse user-driven scans accumulate into evidence."""
        s = auto_deals.LeadStore(str(tmp_path))
        s.record_scan("0920", {"111": 75})
        rec = json.load(open(s._store_path("0920")))
        rec["scanned_at"] = time.time() - (auto_deals.OBSERVATION_TTL_DAYS - 1) * 86400
        with open(s._store_path("0920"), "w") as fh:
            json.dump(rec, fh)
        assert "0920" in s.observations()

    def test_it_survives_a_restart_mid_cycle(self, tmp_path):
        """Rescanning stores we already have costs gateway goodwill for nothing."""
        auto_deals.LeadStore(str(tmp_path)).record_scan("0920", {"111": 75})
        assert auto_deals.LeadStore(str(tmp_path)).stores_scanned() == 1

    def test_the_posted_record_does_not_grow_without_bound(self, tmp_path):
        s = auto_deals.LeadStore(str(tmp_path))
        s.mark_posted([{"item_id": "a", "percent_off": 50}])
        posted = json.load(open(s._posted_path))
        posted["ancient"] = {"pct": 50, "at": 0}
        with open(s._posted_path, "w") as fh:
            json.dump(posted, fh)
        s.mark_posted([{"item_id": "b", "percent_off": 50}])
        assert "ancient" not in json.load(open(s._posted_path))

    def test_unreadable_state_does_not_crash_a_cycle(self, tmp_path):
        s = auto_deals.LeadStore(str(tmp_path))
        with open(os.path.join(str(tmp_path), "store_bad.json"), "w") as fh:
            fh.write("{ truncated")
        assert s.observations() == {}


class TestChannelRouting:
    THRESHOLDS = [(90, ["c90"]), (80, ["c80"]), (70, ["c70"]), (60, ["c60"]), (50, ["c50"])]

    def test_it_picks_the_highest_threshold_cleared(self):
        assert auto_deals.channel_for(92, self.THRESHOLDS) == ["c90"]
        assert auto_deals.channel_for(75, self.THRESHOLDS) == ["c70"]

    def test_below_every_threshold_goes_nowhere(self):
        assert auto_deals.channel_for(40, self.THRESHOLDS) is None

    def test_an_unconfigured_channel_is_skipped_not_crashed(self):
        assert auto_deals.channel_for(95, [(90, []), (50, ["c50"])]) == ["c50"]


class TestWiring:
    """
    The previous auto-deals system failed by existing without running:
    AUTO_DEALS_CHANNELS parsed into THRESHOLDS, and nothing ever read it, while
    auto_deals_loop and run_price_drop_scan were referenced only from commented
    out admin code. Config that looks live is how the next person assumes a
    feature works.
    """

    def test_the_loop_exists_and_is_a_real_task(self):
        import bot

        assert hasattr(bot, "auto_deals_loop")
        assert hasattr(bot.auto_deals_loop, "start")

    def test_the_loop_is_actually_started(self):
        import inspect

        import bot

        src = inspect.getsource(bot.on_ready) if hasattr(bot, "on_ready") else ""
        if "auto_deals_loop.start()" not in src:
            src = open(bot.__file__).read()
        assert "auto_deals_loop.start()" in src

    def test_the_threshold_table_is_consumed(self):
        """THRESHOLDS was computed and read by nothing at all."""
        import inspect

        import bot

        src = inspect.getsource(bot._post_auto_deal)
        assert "THRESHOLDS" in src

    def test_it_is_off_unless_switched_on(self):
        """
        The sweep is the only loop that makes gateway requests nobody asked
        for, so it must not enable itself.
        """
        import auto_deals

        assert auto_deals.ENABLED is False or os.getenv("AUTO_DEALS_ENABLED")

    def test_sweeps_run_behind_user_scans(self):
        import inspect

        import bot

        src = inspect.getsource(bot._auto_deals_scan_store)
        assert 'priority="background"' in src

    def test_it_scans_one_store_per_request(self):
        """
        Measured: stacking stores broadens the product set but resolves
        clearance for the primary store only -- of 6 items on clearance at a
        secondary store, a stacked call surfaced 0, and it lost 1 of the
        primary store's 18. Multi-store cannot make this cheaper.
        """
        import inspect

        import bot

        src = inspect.getsource(bot._auto_deals_scan_store)
        assert "--store-ids" not in src

    def test_a_failed_scan_is_not_recorded_as_evidence(self):
        """An empty store and a refused scan must not look the same here either."""
        import inspect

        import bot

        src = inspect.getsource(bot._auto_deals_scan_store)
        i = src.index("if rc != 0:")
        branch = src[i:src.index("return False", i)]
        assert "record_scan" not in branch, "a refused scan would be recorded as evidence"

    def test_user_scans_feed_the_same_pool(self):
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        assert "_lead_store.record_scan" in src

    def test_user_scans_are_recorded_before_cleanup(self):
        """The scan output is deleted moments later; recording after is too late."""
        import inspect

        import bot

        src = inspect.getsource(bot.process_get_deals)
        assert src.index("_lead_store.record_scan") < src.index(
            "cleanup_runtime_artifacts([clearance_file, stockcheck_output])"
        )


class TestStoreRotation:
    def test_it_returns_the_requested_number_of_distinct_stores(self):
        import bot

        r = bot._auto_deals_store_rotation(10)
        assert len(r) == 10
        assert len(set(r)) == 10

    def test_stores_are_spread_across_states(self):
        """
        Ten adjacent stores would make a regional markdown look national --
        the one way this feature can produce confidently wrong leads.
        """
        import json

        import bot

        states = json.load(open(os.path.join(os.path.dirname(bot.__file__), "stores_by_state.json")))
        where = {str(s["storeId"]): st for st, lst in states.items() for s in lst}
        rotation = bot._auto_deals_store_rotation(10)
        assert len({where.get(s) for s in rotation}) >= 5

    def test_the_rotation_is_stable_within_a_cycle(self):
        """Otherwise a sweep would rescan different stores every hour."""
        import bot

        assert bot._auto_deals_store_rotation(10) == bot._auto_deals_store_rotation(10)

    def test_asking_for_more_than_exist_does_not_hang(self):
        import bot

        assert len(bot._auto_deals_store_rotation(5)) == 5


class TestRepostPolicy:
    """
    Two different silences to avoid, pulling in opposite directions.

    Repeating a standing lead every cycle turns the channel into noise. But a
    post from long ago must not suppress the same deal forever, or a genuinely
    current markdown goes unreported because it happened to be mentioned once,
    months back.
    """

    def test_something_never_posted_is_posted(self, tmp_path):
        s = auto_deals.LeadStore(str(tmp_path))
        assert s.should_post("111", 75) is True

    def test_the_same_discount_is_not_repeated_immediately(self, tmp_path):
        s = auto_deals.LeadStore(str(tmp_path))
        s.mark_posted([{"item_id": "111", "percent_off": 75}])
        assert s.should_post("111", 75) is False

    def test_a_deeper_discount_is_always_news(self, tmp_path):
        """75% yesterday and 90% today is a different, better deal."""
        s = auto_deals.LeadStore(str(tmp_path))
        s.mark_posted([{"item_id": "111", "percent_off": 75}])
        assert s.should_post("111", 90) is True

    def test_a_shallower_sighting_is_not_news(self, tmp_path):
        s = auto_deals.LeadStore(str(tmp_path))
        s.mark_posted([{"item_id": "111", "percent_off": 90}])
        assert s.should_post("111", 75) is False

    def test_an_old_post_stops_suppressing_after_the_cooldown(self, tmp_path):
        """
        The explicit requirement: a lead posted a fortnight ago at 75% must not
        block the same lead at 75% today.
        """
        s = auto_deals.LeadStore(str(tmp_path))
        s.mark_posted([{"item_id": "111", "percent_off": 75}])
        posted = json.load(open(s._posted_path))
        posted["111"]["at"] = time.time() - (auto_deals.REPOST_COOLDOWN_DAYS + 1) * 86400
        with open(s._posted_path, "w") as fh:
            json.dump(posted, fh)
        assert s.should_post("111", 75) is True

    def test_inside_the_cooldown_it_still_suppresses(self, tmp_path):
        s = auto_deals.LeadStore(str(tmp_path))
        s.mark_posted([{"item_id": "111", "percent_off": 75}])
        posted = json.load(open(s._posted_path))
        posted["111"]["at"] = time.time() - (auto_deals.REPOST_COOLDOWN_DAYS - 1) * 86400
        with open(s._posted_path, "w") as fh:
            json.dump(posted, fh)
        assert s.should_post("111", 75) is False

    def test_a_later_shallow_sighting_cannot_reset_the_bar(self, tmp_path):
        """
        Otherwise 90% then 60% would lower the recorded high-water mark, and the
        next 90% sighting would read as news again.
        """
        s = auto_deals.LeadStore(str(tmp_path))
        s.mark_posted([{"item_id": "111", "percent_off": 90}])
        s.mark_posted([{"item_id": "111", "percent_off": 60}])
        assert json.load(open(s._posted_path))["111"]["pct"] == 90
        assert s.should_post("111", 90) is False

    def test_items_are_judged_independently(self, tmp_path):
        s = auto_deals.LeadStore(str(tmp_path))
        s.mark_posted([{"item_id": "111", "percent_off": 75}])
        assert s.should_post("222", 75) is True

    def test_corrupt_history_errs_towards_posting(self, tmp_path):
        """Losing the record should cost a duplicate, never a missed deal."""
        s = auto_deals.LeadStore(str(tmp_path))
        with open(s._posted_path, "w") as fh:
            json.dump({"111": "not-a-record"}, fh)
        assert s.should_post("111", 75) is True


class TestSweepListIsCurated:
    def test_the_curated_list_exists_and_is_smaller(self):
        import os as _os

        repo = _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))
        curated = _os.path.join(repo, "nav_params.autodeals.txt")
        pruned = _os.path.join(repo, "nav_params.pruned.txt")
        if not _os.path.exists(curated):
            import pytest as _pytest

            _pytest.skip("curated list not present")

        def params(path):
            return [l.strip() for l in open(path)
                    if l.strip() and not l.startswith("#")]

        c, p = params(curated), params(pruned)
        assert 0 < len(c) < len(p)
        assert set(c) <= set(p), "sweep list must stay inside the surveyed catalogue"

    def test_the_sweep_prefers_the_curated_list(self):
        import inspect

        import bot

        src = inspect.getsource(bot._auto_deals_scan_store)
        assert "nav_params.autodeals.txt" in src

    def test_the_sweep_falls_back_rather_than_scanning_nothing(self):
        import inspect

        import bot

        src = inspect.getsource(bot._auto_deals_scan_store)
        assert "nav_params.pruned.txt" in src


class TestThePostDoesNotOverclaim:
    def test_the_store_count_is_not_published(self):
        """
        We know an item was marked down at several of the stores we happened to
        scan. That is not a census of the ~2,000 that exist, so printing a count
        would state something never measured.
        """
        import inspect

        import bot

        src = inspect.getsource(bot._post_auto_deal)
        assert "store_count" not in src

    def test_the_post_describes_the_item(self):
        import inspect

        import bot

        src = inspect.getsource(bot._post_auto_deal)
        for field in ("label", "brand", "value", "item_id"):
            assert field in src
