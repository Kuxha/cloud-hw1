# yelp_ingest.py
"""
Ingest Yelp businesses into DynamoDB with:
- Resume support via ingest_state.json
- Duplicate protection (in-memory set + Dynamo PK)
- Rate-limit/backoff handling for Yelp
- Configurable cuisines / per-cuisine counts / page size
- Smarter Yelp queries: categories=<cuisine> + term=restaurants
- Graceful end-of-results handling (Yelp 400 on large offsets)
- Optional fallback to wider location (New York, NY) with Manhattan zip filter

How it works (high level):
1) For each cuisine, we iterate pages (limit=50) until we hit your per-cuisine target
   OR Yelp stops returning results (end-of-results).
2) We normalize, de-dup, and write to DynamoDB.
3) Progress is saved in ingest_state.json so you can Ctrl+C and resume later safely.
"""

import os
import sys
import json
import time
import random
import argparse
import datetime
from decimal import Decimal
from typing import List, Dict, Any

import requests
import boto3
from botocore.exceptions import ClientError

# ---------- Configuration (safe defaults) ----------

DEFAULT_TABLE_NAME = os.getenv("YELP_TABLE", "yelp-restaurants")
DEFAULT_REGION     = os.getenv("AWS_REGION", "us-east-1")
YELP_KEY           = os.getenv("YELP_API_KEY")
STATE_FILE         = os.getenv("YELP_INGEST_STATE", "ingest_state.json")

# Yelp caps search window at ~1000 results. With limit=50, the last valid offset is ~950.
MAX_OFFSET_WINDOW = 1000
MAX_LIMIT         = 50

# A reasonable Manhattan zip filter (most are 100xx; the WTC zipcodes include 1028x)
MANHATTAN_ZIP_PREFIXES = ("100", "102")

DEFAULT_CUISINES = ["indian", "chinese", "italian", "mexican", "japanese"]


# ---------- Helpers ----------

class EndOfResults(Exception):
    """Raised when Yelp signals no more results for the current query (e.g., 400 at high offsets)."""
    pass

def dnow_iso() -> str:
    """UTC timestamp in ISO format (timezone-aware)."""
    return datetime.datetime.now(datetime.timezone.utc).isoformat()

def D(x) -> Decimal:
    """Decimal conversion for DynamoDB (avoid Python float TypeError)."""
    return Decimal(str(x))

def ensure_key():
    if not YELP_KEY:
        print("ERROR: YELP_API_KEY not set in env")
        sys.exit(1)

def load_state() -> dict:
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r") as f:
            try:
                return json.load(f)
            except Exception:
                return {}
    return {}

def save_state(state: dict) -> None:
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, STATE_FILE)

def mk_table(region: str, table_name: str):
    return boto3.resource("dynamodb", region_name=region).Table(table_name)

def backoff_sleep(attempt: int) -> None:
    """Exponential backoff with jitter."""
    base = min(60, (2 ** attempt))
    time.sleep(base * (0.5 + random.random() * 0.5))


# ---------- Yelp calling layer ----------

def yelp_search(cuisine: str, *, limit: int, offset: int, location: str) -> dict:
    """
    Call Yelp /businesses/search.
    - Prefer categories=<cuisine> (official way to target categories)
    - Keep term=restaurants broad for better coverage
    - If 400 occurs at large offsets, treat as EndOfResults (Yelp's way of saying no more pages)
    """
    ensure_key()
    url = "https://api.yelp.com/v3/businesses/search"
    params = {
        "location": location,           # e.g., "Manhattan, NY" or "New York, NY"
        "categories": cuisine,          # <-- key change vs. older scripts
        "term": "restaurants",          # broad term; Yelp will mix best matches within the category
        "limit": min(limit, MAX_LIMIT),
        "offset": offset,
        "sort_by": "best_match",
    }
    headers = {"Authorization": f"Bearer {YELP_KEY}"}

    attempt = 0
    while True:
        try:
            r = requests.get(url, headers=headers, params=params, timeout=30)
            # Rate limit / transient errors → retry with backoff
            if r.status_code == 429 or r.status_code >= 500:
                attempt += 1
                wait = r.headers.get("Retry-After")
                if wait:
                    try:
                        time.sleep(float(wait))
                    except Exception:
                        backoff_sleep(attempt)
                else:
                    backoff_sleep(attempt)
                continue

            if r.status_code == 400:
                # Common when offset exceeds what's available for the query
                raise EndOfResults(f"Yelp 400 at offset={offset} for {cuisine} in {location}")

            r.raise_for_status()
            return r.json()

        except requests.RequestException as e:
            attempt += 1
            if attempt > 6:
                print(f"ERROR: Yelp request failed after retries: {e}")
                raise
            backoff_sleep(attempt)


# ---------- Transformation & Writes ----------

def normalize(b: dict, cuisine: str) -> dict:
    """Map Yelp business -> DynamoDB item schema."""
    loc = b.get("location") or {}
    parts = [
        loc.get("address1"),
        loc.get("address2"),
        loc.get("address3"),
        f'{loc.get("city", "")}, {loc.get("state", "")} {loc.get("zip_code", "")}',
    ]
    address = ", ".join([p for p in parts if p and str(p).strip()])

    coords = b.get("coordinates") or {}
    lat = coords.get("latitude", 0) or 0
    lon = coords.get("longitude", 0) or 0

    return {
        "business_id": b.get("id"),
        "name": b.get("name"),
        "address": address,
        "coordinates": {"lat": D(lat), "lon": D(lon)},
        "review_count": int(b.get("review_count", 0) or 0),
        "rating": D(b.get("rating", 0) or 0),
        "zip_code": (loc.get("zip_code") or ""),
        "cuisine": cuisine.lower(),
        "insertedAtTimestamp": dnow_iso(),
    }

def write_batch(table, items: List[Dict[str, Any]]) -> int:
    """Batch write with upsert semantics on business_id."""
    if not items:
        return 0
    wrote = 0
    with table.batch_writer(overwrite_by_pkeys=["business_id"]) as batch:
        for it in items:
            batch.put_item(Item=it)
            wrote += 1
    return wrote


# ---------- Ingestion ----------

def fetch_page(cuisine: str, off: int, page_size: int, location: str) -> List[dict]:
    """Fetch one page from Yelp; return list of business dicts (can be empty)."""
    data = yelp_search(cuisine, limit=page_size, offset=off, location=location)
    return data.get("businesses") or []

def manhattan_only(businesses: List[dict]) -> List[dict]:
    """Post-filter to Manhattan by zip prefix (when we widen to New York, NY)."""
    filtered = []
    for b in businesses:
        zipc = ((b.get("location") or {}).get("zip_code") or "")
        if zipc.startswith(MANHATTAN_ZIP_PREFIXES):
            filtered.append(b)
    return filtered

def ingest_cuisine(cuisine: str, per_cuisine: int, page_size: int, table, state: dict) -> int:
    """
    Ingest 1 cuisine:
    - Try 'Manhattan, NY' first.
    - Stop when we reach per_cuisine or Yelp ends results.
    - If short, widen to 'New York, NY' and post-filter to Manhattan zip codes.
    - Save progress and seen IDs in ingest_state.json.
    """
    done_key = f"{cuisine}:done"
    seen_key = f"{cuisine}:seen"

    if state.get(done_key):
        print(f"✓ {cuisine}: already completed, skipping (resume state)")
        return 0

    seen = set(state.get(seen_key, []))
    total_written = 0

    def process_loop(location_label: str) -> None:
        """Inner loop to page through Yelp results for a location label."""
        nonlocal total_written, seen

        off = 0
        while total_written < per_cuisine:
            if off > MAX_OFFSET_WINDOW - page_size:
                # Do not exceed Yelp's 1000 window by offset
                break

            try:
                businesses = fetch_page(cuisine, off, page_size, location_label)
            except EndOfResults:
                break

            if location_label == "New York, NY":
                businesses = manhattan_only(businesses)

            if not businesses:
                # Either a sparse pocket or we're at the end of results
                break

            docs = []
            for b in businesses:
                bid = b.get("id")
                if not bid or bid in seen:
                    continue
                docs.append(normalize(b, cuisine))
                seen.add(bid)

            # Cap to what's left for this cuisine
            remaining = per_cuisine - total_written
            if len(docs) > remaining:
                docs = docs[:remaining]

            wrote = write_batch(table, docs)
            total_written += wrote

            # Persist progress
            state[seen_key] = list(seen)
            save_state(state)

            print(f"{cuisine} [{location_label}]: offset {off} → fetched {len(businesses)}, wrote {wrote}, total {total_written}/{per_cuisine}")

            off += page_size
            time.sleep(0.3)  # be polite

    # 1) Primary: Manhattan, NY
    process_loop("Manhattan, NY")

    # 2) Fallback: widen to New York, NY and post-filter to Manhattan zips
    if total_written < per_cuisine:
        short = per_cuisine - total_written
        print(f"{cuisine}: still need {short}. Widening to 'New York, NY' and filtering to Manhattan zips…")
        process_loop("New York, NY")

    # Mark done (even if we couldn't reach target; prevents infinite retrying forever)
    state[done_key] = True
    save_state(state)
    print(f"✓ {cuisine}: completed with {total_written} items")
    return total_written


# ---------- CLI ----------

def main():
    parser = argparse.ArgumentParser(
        description="Ingest Yelp businesses into DynamoDB with resume & rate-limit safety."
    )
    parser.add_argument("--cuisines", nargs="*", default=DEFAULT_CUISINES,
                        help="List of cuisines (default: 5 standard cuisines)")
    parser.add_argument("--per-cuisine", type=int, default=220,
                        help="Target per cuisine (default 220 ⇒ ~1100 total)")
    parser.add_argument("--page-size", type=int, default=50,
                        help="Yelp page size (max 50)")
    parser.add_argument("--region", default=DEFAULT_REGION,
                        help="AWS region for DynamoDB table (default from env/AWS config)")
    parser.add_argument("--table", default=DEFAULT_TABLE_NAME,
                        help="DynamoDB table name (default 'yelp-restaurants')")

    args = parser.parse_args()

    ensure_key()
    table = mk_table(args.region, args.table)
    state = load_state()

    print(f"Target table: {args.table} (region {args.region})")
    print(f"Cuisines: {', '.join(args.cuisines)}  | per-cuisine: {args.per_cuisine} | page-size: {args.page_size}")
    print(f"State file: {STATE_FILE}")
    print("Starting ingestion...\n")

    grand_total = 0
    for cuisine in args.cuisines:
        grand_total += ingest_cuisine(cuisine.lower(), args.per_cuisine, args.page_size, table, state)

    print(f"\n🎯 DONE. Inserted ~{grand_total} items across cuisines: {', '.join(args.cuisines)}")
    print("You can re-run this script anytime; it will resume where it left off safely.")

if __name__ == "__main__":
    main()
