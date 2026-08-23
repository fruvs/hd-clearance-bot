"""
Regenerate ``nav_params.autodeals.txt`` -- the department families worth
sweeping many stores for.

This is the provenance of that list, not part of the running bot. It reads the
JSONL a ``stockcheck.py`` survey leaves behind, maps each nav-param to the
department name it actually returned, and keeps the durable-goods families.

Matching is on word starts, not raw substrings: a naive 'cord' in the exclude
list matched 'Cordless', which threw out cordless chainsaws and drills -- the
single most resale-relevant family there is.

Usage::

    python tools_curate_autodeals.py survey.stockcheck.jsonl [more.jsonl ...]

The survey files are scan artefacts, deliberately not shipped with the repo, so
they are arguments rather than defaults. Re-run after a fresh survey: department
names drift.
"""
import argparse
import collections
import json
import os
import re
import statistics

INCLUDE = [
    # power tools and the systems around them
    "power tool", "drill", "saw", "nailer", "impact driver", "impact wrench",
    "grinder", "sander", "rotary hammer", "oscillating", "router", "planer",
    "lathe", "tool storage", "tool chest", "combo kit", "air compressor",
    "power tool battery", "power tool batteries", "level",
    # outdoor power equipment
    "trimmer", "chainsaw", "chain saw", "mower", "blower", "generator",
    "pressure washer", "edger", "tiller", "snow blower", "log splitter",
    # major appliances
    "refrigerator", "freezer", "washer", "dryer", "dishwasher", "microwave",
    "range", "cooktop", "oven", "appliance", "vacuum", "carpet cleaner",
    # grills and outdoor cooking
    "grill", "smoker", "pizza oven", "fryer", "griddle",
    # flooring
    "flooring", "hardwood", "laminate", "vinyl plank", "tile", "carpet",
    "underlayment",
    # doors, windows, millwork
    "door", "window", "shutter",
    # kitchen and bath fixtures
    "vanit", "sink", "faucet", "toilet", "shower", "bathtub", "cabinet",
    "countertop",
    # water heating, HVAC, pumps
    "water heater", "furnace", "air conditioner", "heat pump", "mini split",
    "dehumidifier", "humidifier", "air purifier", "sump pump", "well pump",
    "heater", "fireplace",
    # lighting fixtures
    "ceiling light", "chandelier", "pendant", "vanity light", "ceiling fan",
    "track lighting", "landscape lighting", "wall light",
    # security and smart home
    "security camera", "doorbell", "thermostat", "smart lock", "deadbolt",
    "safe", "detector",
    # storage and structures
    "shed", "garage storage", "shelving", "workbench", "gazebo", "pergola",
    "playset", "railing",
    # ladders and material handling
    "ladder", "hand truck", "wheelbarrow",
    # furniture and patio
    "patio", "outdoor dining", "sectional", "fire pit", "hose reel",
]

# These beat the include list. Consumables and trim: a deep discount on them is
# real, but not worth sweeping thirty stores to find.
EXCLUDE = [
    # Consumables, fasteners, trim and accessories. Listed as whole words on
    # purpose: a prefix match on "chain" swallows "Chainsaws", "trim" swallows
    # "Trimmers", "cord" swallows "Cordless" and "nail" swallows "Nailers" --
    # which would reject the most resale-relevant families there are.
    "blade", "blades", "bit", "bits", "chain", "chains", "line", "lines",
    "belt", "belts", "filter", "filters", "screw", "screws", "nail", "nails",
    "fitting", "fittings", "connector", "connectors", "cover", "covers",
    "mat", "mats", "cushion", "cushions", "seed", "seeds", "food",
    "cleaner", "cleaners", "detergent", "detergents", "wipe", "wipes",
    "paint", "paints", "glove", "gloves", "cloth", "cloths", "bag", "bags",
    "accessory", "accessories", "part", "parts", "hardware", "knob", "knobs",
    "pull", "pulls", "hinge", "hinges", "handle", "handles", "caulk",
    "adhesive", "adhesives", "grout", "sealer", "sealers", "stain", "stains",
    "bulb", "bulbs", "shade", "shades", "socket", "sockets", "plate",
    "plates", "wire", "wires", "cord", "cords", "tape", "tapes", "strip",
    "strips", "trim", "spice", "spices", "candle", "candles", "box", "boxes",
]


def _starts(text, words):
    return any(re.search(r"\b" + re.escape(w), text) for w in words)


def _whole(text, words):
    return any(re.search(r"\b" + re.escape(w) + r"\b", text) for w in words)


def classify(dept: str) -> bool:
    d = dept.lower()
    if _whole(d, EXCLUDE):
        return False
    return _starts(d, INCLUDE)


HERE = os.path.dirname(os.path.abspath(__file__))


def sample(rows, title, n=14):
    seen = set()
    print(title)
    for _raw, dept, vs in sorted(rows, key=lambda x: -(statistics.median(x[2]) if x[2] else 0)):
        if dept in seen:
            continue
        seen.add(dept)
        med = statistics.median(vs) if vs else 0
        print(f"   ${med:>8.2f}  {dept}")
        if len(seen) >= n:
            break


def parse_args(argv=None):
    ap = argparse.ArgumentParser(
        description="Regenerate nav_params.autodeals.txt from stockcheck survey JSONL.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument(
        "surveys", nargs="+", metavar="SURVEY.jsonl",
        help="stockcheck survey JSONL to read department names and clearance prices from",
    )
    ap.add_argument(
        "--pruned", default=os.path.join(HERE, "nav_params.pruned.txt"),
        help="the nav-param list to curate down (default: the one shipped here)",
    )
    ap.add_argument(
        "--out", default=os.environ.get("AUTO_DEALS_LIST_OUT",
                                        os.path.join(HERE, "nav_params.autodeals.txt")),
        help="where to write the sweep list (default: nav_params.autodeals.txt here)",
    )
    return ap.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)

    # Imported inside main so `--help` works on a checkout whose runtime deps
    # (curl_cffi, httpx, orjson) are not installed.
    import stockcheck as sc

    by_nav, vals = {}, collections.defaultdict(list)
    for path in args.surveys:
        with open(path) as fh:
            for line in fh:
                d = json.loads(line)
                nav, dept = d.get("navParam"), (d.get("dept") or "")
                if nav and dept:
                    by_nav.setdefault(nav, collections.Counter())[dept] += 1
                c = (d.get("pricing") or {}).get("clearance")
                if c and c.get("percentageOff") is not None and nav:
                    vals[nav].append(c.get("value") or 0)

    with open(args.pruned) as fh:
        pruned = [ln.strip() for ln in fh if ln.strip() and not ln.startswith("#")]
    norm = {sc.normalize_nav_for_scan(p): p for p in pruned}

    keep, drop = [], []
    for n, raw in norm.items():
        depts = by_nav.get(n)
        if not depts:
            continue
        dept = depts.most_common(1)[0][0]
        (keep if classify(dept) else drop).append((raw, dept, vals.get(n, [])))

    if not keep:
        raise SystemExit(
            "no nav-params matched the survey -- wrong survey file, or the "
            "pruned list and the survey are from different scans"
        )

    kv = [v for _, _, vs in keep for v in vs]
    dv = [v for _, _, vs in drop for v in vs]
    print(f"selected {len(keep)} params / rejected {len(drop)}")
    if kv and dv:
        print(f"median clearance price -- selected ${statistics.median(kv):.2f}, "
              f"rejected ${statistics.median(dv):.2f}")
    print(f"scan cost: {len(keep)}/{len(pruned)} = {100*len(keep)/len(pruned):.0f}% of a full scan\n")

    sample(keep, "SELECTED (top by median clearance price):")
    print()
    sample(drop, "REJECTED (highest-value rejects -- check nothing good is here):")

    with open(args.out, "w") as fh:
        fh.write(
            "# Auto-deals sweep list.\n#\n"
            "# Durable-goods categories worth scanning many stores for: power tools,\n"
            "# outdoor power equipment, appliances, grills, flooring, doors and windows,\n"
            "# kitchen and bath fixtures, HVAC, lighting fixtures, security, storage,\n"
            "# ladders and patio. Consumables, fasteners, filters and trim are excluded --\n"
            "# a 90%-off drain plug is a real clearance but not worth a thirty-store sweep.\n#\n"
            "# Derived from department names observed in real scans, then curated by\n"
            f"# family. {len(keep)} of {len(pruned)} pruned params, so a sweep costs about\n"
            f"# {100*len(keep)/len(pruned):.0f}% of a full store scan.\n#\n"
            "# Regenerate with tools_curate_autodeals.py after a survey; department\n"
            "# names drift.\n")
        for raw, _, _ in sorted(keep):
            fh.write(raw + "\n")
    print(f"\nwrote {len(keep)} params to {args.out}")


if __name__ == "__main__":
    main()
