# yelp_smoke_test.py
import os, sys, json, time, datetime
from decimal import Decimal
import requests
import boto3

TABLE_NAME = os.getenv("YELP_TABLE", "yelp-restaurants")
REGION     = os.getenv("AWS_REGION", "us-east-1")
YELP_KEY   = os.getenv("YELP_API_KEY")

def dnow_iso():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()

def D(x):
    """Safe Decimal converter for floats/numbers."""
    return Decimal(str(x))

def search_yelp(cuisine: str, limit: int = 3):
    if not YELP_KEY:
        print("ERROR: YELP_API_KEY not set")
        sys.exit(1)
    url = "https://api.yelp.com/v3/businesses/search"
    params = {
        "term": f"{cuisine} restaurants",
        "location": "Manhattan, NY",
        "limit": limit,
        "sort_by": "best_match",
    }
    r = requests.get(url, headers={"Authorization": f"Bearer {YELP_KEY}"}, params=params, timeout=30)
    r.raise_for_status()
    return r.json().get("businesses", [])

def normalize(b, cuisine):
    addr = ", ".join([p for p in [b.get("location", {}).get("address1"),
                                  b.get("location", {}).get("address2"),
                                  b.get("location", {}).get("address3"),
                                  f'{b.get("location", {}).get("city", "")}, {b.get("location", {}).get("state", "")} {b.get("location", {}).get("zip_code", "")}'] if p and p.strip()])
    coords = b.get("coordinates") or {}
    return {
        "business_id": b.get("id"),
        "name": b.get("name"),
        "address": addr,
        "coordinates": {
            "lat": D(coords.get("latitude", 0) or 0),
            "lon": D(coords.get("longitude", 0) or 0),
        },
        # ints are fine; floats must be Decimal
        "review_count": int(b.get("review_count", 0) or 0),
        "rating": D(b.get("rating", 0) or 0),
        "zip_code": (b.get("location", {}) or {}).get("zip_code", ""),
        "cuisine": cuisine.lower(),
        "insertedAtTimestamp": dnow_iso(),
    }

def write_items(items):
    ddb = boto3.resource("dynamodb", region_name=REGION)
    table = ddb.Table(TABLE_NAME)
    with table.batch_writer(overwrite_by_pkeys=["business_id"]) as batch:
        for it in items:
            batch.put_item(Item=it)

def verify():
    # light scan to confirm
    os.system(
        f'aws dynamodb scan --region {REGION} '
        f'--table-name {TABLE_NAME} --limit 5 '
        f'--projection-expression "business_id,#n,rating,review_count,zip_code,cuisine,insertedAtTimestamp" '
        f'--expression-attribute-names \'{{"#n":"name"}}\' | jq .'
    )

def main():
    if len(sys.argv) < 2:
        print("Usage: python yelp_smoke_test.py <cuisine>")
        sys.exit(2)
    cuisine = sys.argv[1]
    businesses = search_yelp(cuisine, limit=3)
    print(f"Fetched {len(businesses)} from Yelp for cuisine='{cuisine}'")

    docs = [normalize(b, cuisine) for b in businesses]
    print("About to write (preview):")
    print(json.dumps(docs, indent=2, default=str))

    write_items(docs)
    print("✅ Wrote to DynamoDB. Verifying with a small scan…")
    verify()

if __name__ == "__main__":
    main()
