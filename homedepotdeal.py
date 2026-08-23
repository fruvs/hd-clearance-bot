#!/usr/bin/env python3
import argparse
import os
import sys
import json
import re
import requests

# ─── 1) State‐slug → table_id ─────────────────────────────────────────────
STATE_TABLE_IDS = {
    "alabama": 116, "alaska": 117, "arizona": 118, "arkansas": 119,
    "california": 120, "colorado": 121, "connecticut": 122, "delaware": 123,
    "florida": 124, "georgia": 125, "hawaii": 126, "idaho": 127,
    "illinois": 128, "indiana": 129, "iowa": 130, "kansas": 131,
    "kentucky": 132, "louisiana": 133, "maine": 134, "maryland": 135,
    "massachusetts": 136, "michigan": 137, "minnesota": 138, "mississippi": 139,
    "missouri": 140, "montana": 141, "nebraska": 142, "nevada": 143,
    "new-hampshire": 144, "new-jersey": 145, "new-mexico": 146, "new-york": 147,
    "north-carolina": 148, "north-dakota": 149, "ohio": 150, "oklahoma": 151,
    "oregon": 152, "pennsylvania": 153, "rhode-island": 154, "south-carolina": 155,
    "south-dakota": 156, "tennessee": 157, "texas": 158, "utah": 159,
    "vermont": 160, "virginia": 161, "washington": 162, "west-virginia": 163,
    "wisconsin": 164, "wyoming": 113
}

# ─── 2) Load your stores_by_state.json ───────────────────────────────────────
def load_stores_by_state():
    path = os.path.join(os.path.dirname(__file__), "stores_by_state.json")
    with open(path) as f:
        return json.load(f)   # e.g. { "WY":[{"storeId":"6005",…},…], … }

# ─── 3) Build code→slug map from slugs (handles hyphens) ───────────────────
def build_code_to_slug():
    m = {}
    for slug in STATE_TABLE_IDS:
        if "-" in slug:
            code = "".join(part[0] for part in slug.split("-")).upper()
        else:
            code = slug[:2].upper()
        m[code] = slug
    return m

# ─── 4) Find which state your store_ids belong to (must all be same) ──────
def compute_state_slug_and_table(store_ids):
    stores_by_state = load_stores_by_state()   # keys like 'WY','NY',…
    store_to_code = {}
    for code, stores in stores_by_state.items():
        for s in stores:
            store_to_code[s["storeId"]] = code

    codes = set()
    for sid in store_ids:
        if sid not in store_to_code:
            print(f"❌ Unknown store ID: {sid}", file=sys.stderr)
            sys.exit(1)
        codes.add(store_to_code[sid])

    if len(codes) > 1:
        print(f"❌ Multiple states found for {store_ids}: {codes}", file=sys.stderr)
        sys.exit(1)

    code = codes.pop()
    slug = build_code_to_slug().get(code)
    table_id = STATE_TABLE_IDS.get(slug)
    if slug is None or table_id is None:
        print(f"❌ No mapping for state code {code}", file=sys.stderr)
        sys.exit(1)

    return slug, table_id

# ─── 5) Fetch, filter by store(s), save output.json ─────────────────────────
def fetch_and_save_wdtable(store_ids, slug, table_id, debug=False):
    # ─── A) GET page → CSRF nonce ────────────────────────────────────────────
    page_url = f"https://homedepot.deal/state-list/{slug}/"
    page_resp = requests.get(page_url)
    page_resp.raise_for_status()

    m = re.search(
        r'<input[^>]+name="wdtNonceFrontendServerSide_\d+"[^>]+value="([0-9a-f]+)"',
        page_resp.text
    )
    if not m:
        raise RuntimeError("❌ Couldn't find wdtNonce in page HTML")
    nonce = m.group(1)

    # ─── B) AJAX endpoint URL ───────────────────────────────────────────────
    ajax_url = (
        f"https://homedepot.deal/wp-admin/admin-ajax.php"
        f"?action=get_wdtable&table_id={table_id}"
    )

    headers = {
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
        "Origin": "https://homedepot.deal",
        "Referer": page_url,
        "User-Agent": "Mozilla/5.0 (compatible)",
        "X-Requested-With": "XMLHttpRequest",
    }

    # ─── C) Build the DataTables payload ────────────────────────────────────
    payload = {
        "draw": "3",                        # DataTables draw counter

        # ─── Columns 0–2 (Photo, Description, Price) ───────────────────
        "columns[0][data]": "0",            # Photo
        "columns[0][name]": "Photo",
        "columns[0][searchable]": "false",
        "columns[0][orderable]": "false",
        "columns[0][search][value]": "",
        "columns[0][search][regex]": "false",

        "columns[1][data]": "1",            # Description
        "columns[1][name]": "Description",
        "columns[1][searchable]": "true",
        "columns[1][orderable]": "true",
        "columns[1][search][value]": "",
        "columns[1][search][regex]": "false",

        "columns[2][data]": "2",            # Price
        "columns[2][name]": "Price",
        "columns[2][searchable]": "true",
        "columns[2][orderable]": "true",
        "columns[2][search][value]": "|",   # range separator
        "columns[2][search][regex]": "false",

        # ─── Column 3: Discount ────────────────────────────────────────
        "columns[3][data]": "3",            # Discount
        "columns[3][name]": "Discount",
        "columns[3][searchable]": "true",
        "columns[3][orderable]": "true",
        "columns[3][search][value]": "|",
        "columns[3][search][regex]": "false",

        # ─── Columns 4–11 (quantity, City, Category, Store, DateAdded, URL, State, clearance) ─────────────────────
        "columns[4][data]": "4",            # quantity
        "columns[4][name]": "quantity",
        "columns[4][searchable]": "true",
        "columns[4][orderable]": "true",
        "columns[4][search][value]": "1|",
        "columns[4][search][regex]": "false",

        "columns[5][data]": "5",            # City
        "columns[5][name]": "City",
        "columns[5][searchable]": "true",
        "columns[5][orderable]": "true",
        "columns[5][search][value]": "",
        "columns[5][search][regex]": "false",

        "columns[6][data]": "6",            # Category
        "columns[6][name]": "Category",
        "columns[6][searchable]": "true",
        "columns[6][orderable]": "false",
        "columns[6][search][value]": "",
        "columns[6][search][regex]": "false",

        "columns[7][data]": "7",            # Store
        "columns[7][name]": "Store",
        "columns[7][searchable]": "true",
        "columns[7][orderable]": "true",
        "columns[7][search][value]": "|", # filter store 
        "columns[7][search][regex]": "false",

        "columns[8][data]": "8",            # DateAdded
        "columns[8][name]": "DateAdded",
        "columns[8][searchable]": "true",
        "columns[8][orderable]": "true",
        "columns[8][search][value]": "|",
        "columns[8][search][regex]": "false",

        "columns[9][data]": "9",            # URL
        "columns[9][name]": "URL",
        "columns[9][searchable]": "true",
        "columns[9][orderable]": "false",
        "columns[9][search][value]": "",
        "columns[9][search][regex]": "false",

        "columns[10][data]": "10",          # State
        "columns[10][name]": "State",
        "columns[10][searchable]": "false",
        "columns[10][orderable]": "false",
        "columns[10][search][value]": "",
        "columns[10][search][regex]": "false",

        "columns[11][data]": "11",          # clearance
        "columns[11][name]": "clearance",
        "columns[11][searchable]": "true",
        "columns[11][orderable]": "false",
        "columns[11][search][value]": "",
        "columns[11][search][regex]": "false",

        # ─── Sort by Discount (col 3) descending ─────────────────────────
        "order[0][column]": "3",            # index 3 = Discount
        "order[0][dir]": "desc",            # highest → lowest

        # ─── Paging & Global Search ───────────────────────────────────
        "start": "0",                       # offset
        "length": "1209048000",                     # page size
        "search[value]": "",                # global filter
        "search[regex]": "false",

        # ─── Security & Range ─────────────────────────────────────────
        "wdtNonce": nonce,                  # freshly scraped CSRF token
        "sRangeSeparator": "|",             # same as above
    }

    # ─── D) Inject Store filter only if user passed any ───────────────────
    if len(store_ids) == 1:
        payload["columns[7][search][value]"] = store_ids[0]
        payload["columns[7][search][regex]"] = "false"
    elif len(store_ids) > 1:
        pattern = "|".join(f"^{s}$" for s in store_ids) + "|"
        payload["columns[7][search][value]"] = pattern
        payload["columns[7][search][regex]"] = "true"
    # else: leave it blank → no store filter

    if debug:
        print("▶ AJAX URL:", ajax_url)
        print("▶ HEADERS:", json.dumps(headers, indent=2))
        print("▶ PAYLOAD:", json.dumps(payload, indent=2))

    # ─── E) Fire the AJAX POST ─────────────────────────────────────────────
    resp = requests.post(ajax_url, headers=headers, data=payload)
    resp.raise_for_status()
    data = resp.json()

    # ─── F) Compute & insert “Original Price” column ────────────────────────
    rows = data.get("data", [])
    enhanced = []
    for row in rows:
        price        = float(row[2].replace("$","").replace(",",""))
        discount_pct = float(row[3].replace("%",""))
        original     = price / (1 - discount_pct/100) if discount_pct < 100 else price
        original_str = f"${original:,.2f}"
        new_row      = row[:3] + [original_str] + row[3:]
        enhanced.append(new_row)
    data["data"] = enhanced

    # ─── G) Save prettified JSON ───────────────────────────────────────────
    with open("output.json","w") as f:
        json.dump(data, f, indent=4)
    print("✅ Saved formatted JSON to output.json")
    return data

# ─── 6) CLI entrypoint ─────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(
        description="Fetch clearance deals for one or more Home Depot stores"
    )
    parser.add_argument(
        "--stores", "-s",
        help="Comma-separated list of store IDs (up to 8). If omitted, fetches all stores in NEW-YORK."
    )
    parser.add_argument(
        "--debug", action="store_true",
        help="Dump AJAX URL, headers & payload"
    )

    args = parser.parse_args()

    # build store_ids list if given
    store_ids = [s.strip() for s in (args.stores or "").split(",") if s.strip()]

    # Decide slug & table_id
    if store_ids:
        slug, table_id = compute_state_slug_and_table(store_ids)
    else:
        # default to NEW-YORK if no stores
        slug     = "new-york"
        table_id = STATE_TABLE_IDS[slug]

    fetch_and_save_wdtable(store_ids, slug, table_id, debug=args.debug)

if __name__ == "__main__":
    main()