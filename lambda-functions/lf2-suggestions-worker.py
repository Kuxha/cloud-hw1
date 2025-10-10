import os, json, random, time
import boto3
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import RefreshableCredentials
from botocore.session import Session
import urllib3

# --- Config from env ---
QUEUE_URL     = os.environ["QUEUE_URL"]
DDB_TABLE     = os.environ["DDB_TABLE"]
OS_ENDPOINT   = os.environ["OS_ENDPOINT"].rstrip("/")
OS_INDEX      = os.environ.get("OS_INDEX", "restaurants")
SES_REGION    = os.environ.get("SES_REGION", "us-east-1")
SES_FROM      = os.environ["SES_FROM"]
NUM_SUGG      = int(os.environ.get("NUM_SUGGESTIONS", "3"))
MAX_PER_RUN   = int(os.environ.get("MAX_PER_RUN", "10"))  # max SQS msgs to process each run

# --- AWS clients ---
sqs = boto3.client("sqs", region_name="us-east-1")
ddb = boto3.resource("dynamodb", region_name="us-east-1").Table(DDB_TABLE)
ses = boto3.client("sesv2", region_name=SES_REGION)

http = urllib3.PoolManager()

# --- SigV4 signer for OpenSearch using botocore (no external deps) ---
def _refresh():
    s = Session()
    c = s.get_credentials().get_frozen_credentials()
    return {
        "access_key": c.access_key,
        "secret_key": c.secret_key,
        "token": c.token,
        "expiry_time": "3024-01-01T00:00:00Z"
    }

creds = RefreshableCredentials.create_from_metadata(metadata=_refresh(), refresh_using=_refresh, method="sts")
botocore_sess = Session()
botocore_sess._credentials = creds
signer = SigV4Auth(creds, "es", "us-east-1")

def os_signed_request(method, path, body=None, params=None, headers=None):
    url = f"{OS_ENDPOINT}{path}"
    if params:
        # simple query string builder
        from urllib.parse import urlencode
        url = f"{url}?{urlencode(params)}"

    headers = headers or {}
    if body is None and method in ("POST","PUT"):
        body = b""
    data = body if isinstance(body, (bytes, bytearray)) else (body.encode("utf-8") if body else None)

    req = AWSRequest(method=method, url=url, data=data, headers=headers)
    signer.add_auth(req)
    prepared = req.prepare()

    resp = http.request(
        method=prepared.method,
        url=prepared.url,
        body=prepared.body,
        headers=dict(prepared.headers),
        timeout=urllib3.Timeout(connect=5.0, read=15.0),
    )
    return resp

def os_query_by_cuisine(cuisine, size=200):
    q = {
        "size": size,
        "query": { "term": { "cuisine": cuisine.lower() } }
    }
    r = os_signed_request(
        "GET",
        f"/{OS_INDEX}/_search",
        body=json.dumps(q),
        headers={"Content-Type": "application/json"}
    )
    if r.status != 200:
        raise RuntimeError(f"OS search failed: {r.status} {r.data[:200]}")
    data = json.loads(r.data.decode())
    hits = data.get("hits", {}).get("hits", [])
    return [ h["_source"]["restaurant_id"] for h in hits if h.get("_source") ]

def ddb_get_many(ids):
    if not ids: return {}
    keys = [{"business_id": {"S": _id}} for _id in ids]
    # BatchGetItem via low-level client to avoid float serialization issues
    client = boto3.client("dynamodb", region_name="us-east-1")
    resp = client.batch_get_item(
        RequestItems={
            DDB_TABLE: { "Keys": keys,
                         "ProjectionExpression": "#id,#n,address,zip_code,rating,review_count",
                         "ExpressionAttributeNames": {"#id":"business_id","#n":"name"} }
        }
    )
    from boto3.dynamodb.types import TypeDeserializer
    d = TypeDeserializer()
    out = {}
    for it in resp.get("Responses", {}).get(DDB_TABLE, []):
        py = { k: d.deserialize(v) for k,v in it.items() }
        out[py["business_id"]] = py
    return out

def format_email(cuisine, time_str, party, items):
    lines = [f"Hello! Here are my {cuisine} restaurant suggestions"
             f"{f' for {party} people' if party else ''}"
             f"{f', for {time_str}' if time_str else ''}:"]
    for i, r in enumerate(items, 1):
        name = r.get("name","(unknown)")
        addr = r.get("address","(no address)")
        rating = r.get("rating")
        revs = r.get("review_count")
        extra = []
        if rating is not None: extra.append(f"rating {rating}")
        if revs is not None:   extra.append(f"{revs} reviews")
        suffix = f" ({', '.join(extra)})" if extra else ""
        lines.append(f"{i}. {name}, located at {addr}{suffix}")
    lines.append("Enjoy your meal!")
    return "\n".join(lines)

def parse_message(m):
    # Body is expected to be JSON (from LF1)
    try:
        body = json.loads(m["Body"])
    except Exception:
        return {}
    # support multiple possible field names
    cuisine = body.get("cuisine") or body.get("Cuisine") or body.get("food") or body.get("Food")
    email   = body.get("email")   or body.get("Email")   or body.get("to")   or body.get("recipient")
    time_s  = body.get("dining_time") or body.get("time") or body.get("date_time") or body.get("when")
    party   = body.get("party_size") or body.get("num_people") or body.get("people")
    try:
        party = int(party) if party is not None else None
    except Exception:
        party = None
    return {
        "cuisine": cuisine.strip().lower() if isinstance(cuisine, str) else None,
        "email": email,
        "time": time_s,
        "party": party
    }

def handle_one(msg):
    parsed = parse_message(msg)
    if not parsed.get("cuisine") or not parsed.get("email"):
        # Missing required info; leave message for retry/DLQ
        print(f"Skipping message (missing cuisine/email): {msg.get('MessageId')}")
        return False

    cuisine = parsed["cuisine"]
    email = parsed["email"]
    # 1) Get a pool of IDs from OpenSearch, sample N
    ids = os_query_by_cuisine(cuisine, size=200)
    if not ids:
        print(f"No OS results for cuisine={cuisine}")
        return False

    picked = random.sample(ids, min(NUM_SUGG, len(ids)))
    # 2) Hydrate from Dynamo
    docs = ddb_get_many(picked)
    ordered = [docs[i] for i in picked if i in docs]
    if not ordered:
        print(f"No DDB docs for picked IDs: {picked}")
        return False

    # 3) Send email
    text = format_email(cuisine, parsed.get("time"), parsed.get("party"), ordered)
    ses.send_email(
        FromEmailAddress=SES_FROM,
        Destination={"ToAddresses": [email]},
        Content={"Simple": {
            "Subject": {"Data": f"{cuisine.title()} restaurants for you"},
            "Body": {"Text": {"Data": text}}
        }}
    )
    print(f"Emailed {email} suggestions for cuisine={cuisine}")
    return True

def receive_messages(max_msgs=MAX_PER_RUN):
    resp = sqs.receive_message(
        QueueUrl=QUEUE_URL,
        MaxNumberOfMessages=min(10, max_msgs),
        WaitTimeSeconds=1,
        VisibilityTimeout=30
    )
    return resp.get("Messages", [])

def delete_message(receipt_handle):
    sqs.delete_message(QueueUrl=QUEUE_URL, ReceiptHandle=receipt_handle)

def lambda_handler(event, context):
    processed = 0
    msgs = receive_messages(MAX_PER_RUN)
    while msgs:
        for m in msgs:
            ok = False
            try:
                ok = handle_one(m)
            except Exception as e:
                print(f"Error handling message {m.get('MessageId')}: {e}")
            if ok:
                delete_message(m["ReceiptHandle"])
                processed += 1
        if processed >= MAX_PER_RUN:
            break
        msgs = receive_messages(MAX_PER_RUN - processed)
    return {"processed": processed}
