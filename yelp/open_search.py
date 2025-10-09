#!/usr/bin/env python3
"""
opensearch_load.py
- Scans DynamoDB table `yelp-restaurants`
- Indexes {restaurant_id, cuisine, doc_type="Restaurant"} into OpenSearch index `restaurants`
- SigV4 signing by default (requests-aws4auth)
- Safe bulk (500 docs/chunk), retries with backoff
"""

import os, sys, time, json, argparse, math, random
import boto3, requests
from botocore.config import Config
from requests_aws4auth import AWS4Auth

DEF_TABLE   = os.getenv("YELP_TABLE", "yelp-restaurants")
DEF_INDEX   = os.getenv("OS_INDEX", "restaurants")
DEF_REGION  = os.getenv("AWS_REGION", "us-east-1")

def sigv4_session(region, service="es"):
    sess = boto3.Session()
    creds = sess.get_credentials().get_frozen_credentials()
    return AWS4Auth(creds.access_key, creds.secret_key, region, service, session_token=creds.token)

def backoff_sleep(attempt):
    # jittered exponential, capped ~30s
    time.sleep(min(30, (2 ** attempt) * (0.5 + random.random() * 0.5)))

def bulk_post(os_endpoint, index, bulk_lines, auth=None):
    url = f"{os_endpoint}/_bulk"
    data = "\n".join(bulk_lines) + "\n"
    headers = {"Content-Type": "application/x-ndjson"}
    attempt = 0
    while True:
        try:
            if auth:
                r = requests.post(url, data=data, headers=headers, auth=auth, timeout=60)
            else:
                r = requests.post(url, data=data, headers=headers, timeout=60)
            if r.status_code in (429,) or r.status_code >= 500:
                attempt += 1
                backoff_sleep(attempt)
                continue
            r.raise_for_status()
            resp = r.json()
            # If bulk has per-item errors, surface a summary
            if resp.get("errors"):
                errored = sum(1 for it in resp.get("items", []) if any(v.get("error") for v in it.values()))
                print(f"⚠️  Bulk completed with {errored} item errors.")
            return resp
        except requests.RequestException as e:
            attempt += 1
            if attempt > 6: raise
            backoff_sleep(attempt)

def scan_dynamo(table, projection=("business_id","cuisine"), region=DEF_REGION):
    ddb = boto3.client("dynamodb", region_name=region, config=Config(retries={"max_attempts": 10}))
    pe = ",".join([f"#{i}" for i,_ in enumerate(projection)])
    ean = {f"#{i}": n for i,n in enumerate(projection)}
    eks = None
    while True:
        kwargs = {
            "TableName": table,
            "ProjectionExpression": pe,
            "ExpressionAttributeNames": ean,
        }
        if eks: kwargs["ExclusiveStartKey"] = eks
        resp = ddb.scan(**kwargs)
        items = resp.get("Items", [])
        for it in items:
            # unmarshall minimal fields
            bid = it.get("business_id", {}).get("S")
            cui = it.get("cuisine", {}).get("S")
            if bid and cui:
                yield bid, cui.lower()
        eks = resp.get("LastEvaluatedKey")
        if not eks: break

def make_action_and_source(index, _id, cuisine):
    action = {"index": {"_index": index, "_id": _id}}
    source = {"restaurant_id": _id, "cuisine": cuisine, "doc_type": "Restaurant"}
    return json.dumps(action), json.dumps(source)

def main():
    ap = argparse.ArgumentParser(description="Load (restaurant_id, cuisine) from DynamoDB into OpenSearch")
    ap.add_argument("--table", default=DEF_TABLE, help="DynamoDB table (default yelp-restaurants)")
    ap.add_argument("--index", default=DEF_INDEX, help="OpenSearch index (default restaurants)")
    ap.add_argument("--os-endpoint", required=True, help="OpenSearch endpoint, e.g. https://search-xxx.es.amazonaws.com")
    ap.add_argument("--region", default=DEF_REGION, help="AWS region for both DDB and signing (default us-east-1)")
    ap.add_argument("--batch-size", type=int, default=500, help="Bulk size (default 500)")
    ap.add_argument("--no-sign", action="store_true", help="Do not use SigV4 (only if domain is public/IP-allow)")
    args = ap.parse_args()

    print(f"Source DDB table: {args.table} ({args.region})")
    print(f"Target OpenSearch: {args.os_endpoint}  index={args.index}")
    print(f"Batch size: {args.batch_size} | Signing: {'OFF' if args.no_sign else 'ON (SigV4)'}")

    auth = None if args.no_sign else sigv4_session(args.region)

    # Stream → Bulk
    batch, total = [], 0
    seen = set()  # guard against accidental dup IDs in table
    for bid, cui in scan_dynamo(args.table, region=args.region):
        if bid in seen: continue
        seen.add(bid)
        a, s = make_action_and_source(args.index, bid, cui)
        batch.append(a); batch.append(s)
        if len(batch) >= args.batch_size * 2:
            bulk_post(args.os_endpoint, args.index, batch, auth=auth)
            total += (len(batch)//2)
            print(f"Indexed {total} docs...")
            batch.clear()

    if batch:
        bulk_post(args.os_endpoint, args.index, batch, auth=auth)
        total += (len(batch)//2)
        print(f"Indexed {total} docs (final flush).")

    print("✅ Done.")

if __name__ == "__main__":
    main()
