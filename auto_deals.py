#!/usr/bin/env python3
"""
Cross-store clearance leads.

A single store's clearance list is mostly local noise: a manager marking down
what did not move. The valuable signal is the same item marked down at the same
percentage across geographically separated stores, because that is what a
corporate markdown looks like -- broadly available, and often still rolling out.

Measured on two real store scans (MA and NJ, full pruned catalogue):

    store 2667: 417 clearance items
    store 0920: 284 clearance items
    on clearance at both: 97
    identical percentage off at both: 81 of 97 (84%)

That 84% is why a lead is keyed on (itemId, percentageOff) rather than itemId
alone. Two stores agreeing on 75% off is a markdown; two stores at 30% and 60%
are two managers.

Why every store in a cycle must be scanned with the SAME nav params
------------------------------------------------------------------
An item can only be observed as multi-store if the category holding it was
asked about at each store. Sampling nav params independently per store makes
detection a coin flip raised to the number of stores required: with a 150-param
slice of a 764-param catalogue, the chance a param runs at three given stores is
0.008, which turns 97 real overlaps into essentially none. The failure looks
exactly like "there aren't many multi-store deals", which is why it is worth
stating rather than discovering.

Stacking stores in one request does not help either. multiStoreIds broadens the
product set but pricing -- and therefore clearance -- is resolved for the primary
store only. Measured: of 6 items on clearance at the secondary store, the
stacked call surfaced 0, and it lost 1 of the primary store's 18.
"""

import json
import logging
import os
import time
from collections import defaultdict
from typing import Dict, Iterable, List, Optional, Tuple

import result_cache

logger = logging.getLogger(__name__)

# How many stores must agree before an item is a lead.
MIN_STORES = int(os.getenv("AUTO_DEALS_MIN_STORES", "3"))

# Floor for consideration; the channel routing takes it from here. There is no
# price floor on purpose: a $4 item at 90% off belongs in the 90% channel just
# as much as a $400 one. Resale strategies differ -- some people want depth,
# some want volume -- so the categories swept are curated instead, and whatever
# is found inside them is reported.
MIN_PERCENT = int(os.getenv("AUTO_DEALS_MIN_PERCENT", "50"))

# How long an observation stays evidence. A markdown seen last Tuesday is still
# a fact, but a store seen three weeks ago has almost certainly moved the stock,
# and pairing it with today would report a lead that no longer exists anywhere.
OBSERVATION_TTL_DAYS = float(os.getenv("AUTO_DEALS_OBSERVATION_TTL_DAYS", "7"))

# How long before the same item at the same discount may be posted again. Two
# jobs at once: stop the channel repeating a standing lead every cycle, and stop
# a post from months ago silently suppressing the same deal forever.
REPOST_COOLDOWN_DAYS = float(os.getenv("AUTO_DEALS_REPOST_COOLDOWN_DAYS", "7"))

# Stores scanned per cycle.
STORES_PER_CYCLE = int(os.getenv("AUTO_DEALS_STORES_PER_CYCLE", "10"))

ENABLED = os.getenv("AUTO_DEALS_ENABLED", "0").strip().lower() in {"1", "true", "yes", "on"}


def _cycle_id(now: Optional[float] = None) -> str:
    """The clearance cycle a scan belongs to, for reporting and for the sweep."""
    return result_cache.next_drop_boundary().strftime("%Y-%m-%dT%H:%M")


def _normalise_item(value) -> dict:
    """
    Accept either a bare percentage or a full record.

    The bare form is what the first version stored, and what a caller with
    nothing but a discount can still pass. Normalising here keeps every reader
    from having to know which shape it is holding.
    """
    if isinstance(value, dict):
        out = {"pct": int(value.get("pct") or 0)}
        for k in ("val", "orig", "label", "brand", "url", "image"):
            if value.get(k) not in (None, ""):
                out[k] = value[k]
        return out
    try:
        return {"pct": int(value)}
    except (TypeError, ValueError):
        return {"pct": 0}


class LeadStore:
    """
    Per-store clearance observations for the current cycle, on disk.

    On disk because the observations are gathered over tens of minutes across
    separate scanner subprocesses, and because a restart in the middle of a
    cycle should not throw away the stores already scanned -- rescanning them
    costs gateway goodwill for data we already had.
    """

    def __init__(self, root: str) -> None:
        self.root = root
        os.makedirs(self.root, exist_ok=True)

    # -- paths ---------------------------------------------------------
    def _store_path(self, store_id: str) -> str:
        return os.path.join(self.root, f"store_{store_id}.json")

    @property
    def _posted_path(self) -> str:
        return os.path.join(self.root, "posted.json")

    # -- recording -----------------------------------------------------
    def record_scan(self, store_id: str, items: Dict[str, dict]) -> None:
        """
        Remember what a store had on clearance.

        Called for scheduled sweeps and for user-driven /getdeals alike: a scan
        a user paid for is exactly as good as evidence, and using it means the
        feature gets stronger the more the bot is used.

        Each item carries its price and name as well as the discount, so a lead
        can be posted without a second lookup -- enrichment is the expensive,
        block-prone phase and is not worth spending to describe something the
        scan already described.
        """
        payload = {
            "store_id": store_id,
            "cycle": _cycle_id(),
            "scanned_at": time.time(),
            "items": {str(k): _normalise_item(v) for k, v in items.items()},
        }
        tmp = self._store_path(store_id) + ".tmp"
        try:
            with open(tmp, "w") as fh:
                json.dump(payload, fh)
            os.replace(tmp, self._store_path(store_id))
        except OSError as exc:
            logger.warning("auto_deals: could not record store %s: %s", store_id, exc)
            return
        logger.info(
            "auto_deals: recorded %d clearance item(s) for store %s", len(items), store_id
        )

    def observations(self) -> Dict[str, Dict[str, dict]]:
        """{store_id: {itemId: record}} for stores scanned inside the window."""
        cutoff = time.time() - OBSERVATION_TTL_DAYS * 86400
        out: Dict[str, Dict[str, dict]] = {}
        if not os.path.isdir(self.root):
            return out
        for name in os.listdir(self.root):
            if not (name.startswith("store_") and name.endswith(".json")):
                continue
            try:
                with open(os.path.join(self.root, name)) as fh:
                    rec = json.load(fh)
            except (OSError, ValueError):
                continue
            # Observations age out rather than being tied to one cycle: a
            # markdown seen on Tuesday is still a fact on Thursday, which is
            # what lets sparse user-driven scans accumulate into evidence.
            if float(rec.get("scanned_at") or 0) < cutoff:
                continue
            out[str(rec.get("store_id"))] = {
                str(k): _normalise_item(v) for k, v in (rec.get("items") or {}).items()
            }
        return out

    def stores_scanned(self) -> int:
        return len(self.observations())

    # -- posting policy ------------------------------------------------
    def _load_posted(self) -> Dict[str, dict]:
        try:
            with open(self._posted_path) as fh:
                data = json.load(fh)
            return data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            return {}

    def should_post(self, item_id: str, percent_off: int) -> bool:
        """
        Is this worth saying again?

        Two different silences to avoid. Repeating a standing lead every cycle
        turns the channel into noise; but a post from long ago must not suppress
        the same deal forever, or a genuinely current markdown goes unreported
        because it happened to be reported once, months back.

        So: a deeper discount is always news, an identical one is news again
        only once the cooldown has passed.
        """
        prior = self._load_posted().get(str(item_id))
        # Anything we cannot read -- missing, or written by an older format --
        # errs towards posting. Losing the record should cost a duplicate, never
        # a missed deal.
        if not isinstance(prior, dict):
            return True
        try:
            prior_pct = int(prior.get("pct") or 0)
            prior_at = float(prior.get("at") or 0)
        except (TypeError, ValueError):
            return True
        if int(percent_off) > prior_pct:
            return True
        return (time.time() - prior_at) >= REPOST_COOLDOWN_DAYS * 86400

    def mark_posted(self, leads: Iterable[dict]) -> None:
        posted = self._load_posted()
        now = time.time()
        for lead in leads:
            item_id = str(lead["item_id"] if isinstance(lead, dict) else lead)
            pct = int(lead.get("percent_off", 0)) if isinstance(lead, dict) else 0
            prior = posted.get(item_id)
            if not isinstance(prior, dict):
                prior = {}
            # Keep the deepest discount reported, so a later shallower sighting
            # cannot reset the bar and let the same news through again.
            posted[item_id] = {"pct": max(pct, int(prior.get("pct") or 0)), "at": now}

        # Forget records older than twice the cooldown: past that they can no
        # longer suppress anything, so keeping them only grows the file.
        horizon = now - 2 * REPOST_COOLDOWN_DAYS * 86400
        posted = {
            k: v for k, v in posted.items()
            if isinstance(v, dict) and float(v.get("at") or 0) >= horizon
        }

        tmp = self._posted_path + ".tmp"
        try:
            with open(tmp, "w") as fh:
                json.dump(posted, fh)
            os.replace(tmp, self._posted_path)
        except OSError:
            pass


def find_leads(
    observations: Dict[str, Dict[str, dict]],
    *,
    min_stores: int = MIN_STORES,
    min_percent: int = MIN_PERCENT,
) -> List[dict]:
    """
    Items marked down to the same percentage at `min_stores` or more stores.

    Keyed on (itemId, percent) deliberately. Two stores at 75% is a corporate
    markdown; the same item at 30% in one store and 60% in another is two
    managers making unrelated decisions, and reporting that as one lead would
    be inventing a pattern out of noise.

    The store count is used to decide, not to display: these are the handful of
    stores we happen to have scanned, not a census of the 2,000-odd that exist,
    so publishing "3 stores" would state something we have not measured.
    """
    grouped: Dict[Tuple[str, int], List[str]] = defaultdict(list)
    detail: Dict[Tuple[str, int], dict] = {}
    observed: Dict[Tuple[str, int], List[dict]] = defaultdict(list)
    all_pcts: Dict[str, List[int]] = defaultdict(list)
    for store_id, items in observations.items():
        for item_id, rec in items.items():
            rec = _normalise_item(rec)
            pct = rec.get("pct")
            if not pct or int(pct) < min_percent:
                continue
            key = (str(item_id), int(pct))
            grouped[key].append(str(store_id))
            observed[key].append(rec)
            all_pcts[str(item_id)].append(int(pct))
            # Keep the fullest description seen; scans differ in what they carry.
            best = detail.get(key) or {}
            if len(rec) > len(best):
                detail[key] = rec

    leads = []
    for (item_id, pct), stores in grouped.items():
        if len(stores) < min_stores:
            continue
        rec = detail.get((item_id, pct), {})
        # Stores price the same markdown differently, so report what was
        # actually seen rather than one store's number dressed up as the truth.
        seen = observed.get((item_id, pct), [])
        vals = sorted(v for v in (r.get("val") for r in seen) if v is not None)
        origs = sorted(v for v in (r.get("orig") for r in seen) if v is not None)
        pcts = sorted(p for p in all_pcts.get(item_id, []) if p is not None)
        leads.append({
            "item_id": item_id,
            "percent_off": pct,
            "percent_range": (pcts[0], pcts[-1]) if pcts else None,
            "stores": sorted(set(stores)),
            "store_count": len(set(stores)),
            "value": vals[0] if vals else rec.get("val"),
            "value_range": (vals[0], vals[-1]) if vals else None,
            "original": origs[0] if origs else rec.get("orig"),
            "original_range": (origs[0], origs[-1]) if origs else None,
            "label": rec.get("label"),
            "brand": rec.get("brand"),
            "url": rec.get("url"),
            "image": rec.get("image"),
            "key": f"{item_id}:{pct}",
        })
    # Deepest discount first, then breadth. Depth is what the channels are
    # organised by, and what a reader is scanning the feed for.
    leads.sort(key=lambda x: (-x["percent_off"], -x["store_count"]))
    return leads


def clearance_items_from_scan(path: str) -> Dict[str, dict]:
    """
    Pull {itemId: record} out of a scanner output file.

    The scan output already carries the discount, the price and the product
    name, so detection and the eventual post both cost no extra requests:
    enrichment is only worth spending on something the scan could not describe.
    """
    out: Dict[str, dict] = {}
    if not path or not os.path.exists(path):
        return out
    try:
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                pricing = d.get("pricing") or {}
                clearance = pricing.get("clearance") or {}
                pct = clearance.get("percentageOff")
                item_id = d.get("itemId")
                if item_id is None or pct is None:
                    continue
                try:
                    rec = {"pct": int(pct)}
                except (TypeError, ValueError):
                    continue
                if clearance.get("value") is not None:
                    rec["val"] = clearance["value"]
                if pricing.get("original") is not None:
                    rec["orig"] = pricing["original"]
                if d.get("label"):
                    rec["label"] = str(d["label"])[:180]
                if d.get("brand"):
                    rec["brand"] = str(d["brand"])[:60]
                if d.get("url"):
                    rec["url"] = str(d["url"])[:300]
                if d.get("image"):
                    rec["image"] = str(d["image"])[:400]
                out[str(item_id)] = rec
    except OSError as exc:
        logger.warning("auto_deals: could not read scan output %s: %s", path, exc)
    return out


def channel_for(percent_off: int, thresholds: List[Tuple[int, list]]) -> Optional[list]:
    """Highest threshold the discount clears, so 92% posts to the 90% channel."""
    for threshold, channels in thresholds:
        if percent_off >= threshold and channels:
            return channels
    return None
