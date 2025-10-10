import os, json, boto3, datetime

LEX_REGION = os.environ.get("LEX_REGION", "us-east-1")
BOT_ID = os.environ["LEX_BOT_ID"]
ALIAS_ID = os.environ["LEX_BOT_ALIAS_ID"]
LOCALE_ID = os.environ.get("LEX_LOCALE_ID", "en_US")

lex = boto3.client("lexv2-runtime", region_name=LEX_REGION)

def _extract_body(event):
    # Supports proxy & non-proxy integrations
    if isinstance(event, dict) and "body" in event:
        body = event.get("body")
        if isinstance(body, str):
            try:
                return json.loads(body)
            except Exception:
                return {}
        elif isinstance(body, dict):
            return body or {}
    if isinstance(event, dict) and "messages" in event:
        return event
    return {}

def _get_user_text(body):
    msgs = (body or {}).get("messages") or []
    if not msgs: return ""
    m0 = msgs[0] or {}
    if "unstructured" in m0: return (m0["unstructured"].get("text") or "").strip()
    if "text" in m0: return (m0.get("text") or "").strip()
    return ""

def _get_sid(event, body):
    sid = None
    if isinstance(event, dict):
        # Proxy
        qs = event.get("queryStringParameters") or {}
        sid = qs.get("sid") or sid

        mv_qs = event.get("multiValueQueryStringParameters") or {}
        if not sid and isinstance(mv_qs.get("sid"), list) and mv_qs["sid"]:
            sid = mv_qs["sid"][0]

        # Non-proxy (Swagger default)
        params = event.get("params") or {}
        qsn = (params.get("querystring") or {})
        sid = qsn.get("sid") or sid

    # Fallback: body field
    if not sid and isinstance(body, dict):
        sid = body.get("sid")

    return sid

def lambda_handler(event, context):
    body = _extract_body(event)
    user_text = _get_user_text(body)

    # DEBUG (temporary): uncomment if you need to see shapes in CW logs
    # print("EVENT KEYS:", list(event.keys()) if isinstance(event, dict) else type(event))
    # print("QS:", event.get("queryStringParameters") if isinstance(event, dict) else None)
    # print("PARAMS:", (event.get("params") or {}).get("querystring") if isinstance(event, dict) else None)
    # print("BODY_HAS_SID:", body.get("sid") if isinstance(body, dict) else None)

    if not user_text:
        return _resp(200, {"messages":[_u("Please type something.")]})

    sid = _get_sid(event, body)
    if not sid:
        # last-resort: requestId (will reset dialog each call)
        sid = (event.get("requestContext", {}) or {}).get("requestId",
              "web-"+datetime.datetime.utcnow().isoformat())

    # print("SESSION_ID_USED:", sid)   # <- helpful while testing

    lex_res = lex.recognize_text(
        botId=BOT_ID, botAliasId=ALIAS_ID, localeId=LOCALE_ID,
        sessionId=sid, text=user_text
    )

    out = []
    for m in lex_res.get("messages", []):
        if m.get("contentType") == "PlainText":
            out.append(_u(m.get("content", "")))
    if not out:
        out.append(_u("Sorry, I didn’t catch that."))

    return _resp(200, {"messages": out})

def _u(text):
    return {"type":"unstructured","unstructured":{
        "id":"1","text":text,"timestamp":datetime.datetime.utcnow().isoformat()
    }}

def _resp(code, body):
    return {
        "statusCode": code,
        "headers": {
            "Content-Type":"application/json",
            "Access-Control-Allow-Origin":"*"
        },
        "body": json.dumps(body)
    }
