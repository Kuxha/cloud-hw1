import json, os, re, boto3, datetime, pprint

# Accept either name to be safe
SQS_URL = os.environ.get("REQUEST_QUEUE_URL") or os.environ.get("QUEUE_URL") or ""
# IMPORTANT: queue is in us-east-1
sqs = boto3.client("sqs", region_name="us-east-1")

SLOT_ORDER = ["Location", "Cuisine", "DiningTime", "NumberOfPeople", "Email"]

def _is_email(s):
    return bool(re.match(r"^[^@]+@[^@]+\.[^@]+$", s or ""))

def _get_slot(slots, name):
    slot = (slots or {}).get(name)
    if not slot: return None
    val = slot.get("value") or {}
    return (val.get("interpretedValue") or
            (val.get("resolvedValues") or [None])[0] or
            val.get("originalValue"))

def _mk_scalar_slot(value):
    return {"shape": "Scalar", "value": {"interpretedValue": str(value)}}

def _merge_slots_with_memory(slots, sa):
    out = {}
    for name in SLOT_ORDER:
        current = _get_slot(slots, name)
        remembered = sa.get(name)
        val = current or remembered
        out[name] = _mk_scalar_slot(val) if val is not None else None
    return out

def _prompt_for(slot_name):
    return {
        "Location": "What city are you dining in?",
        "Cuisine": "What cuisine would you like?",
        "DiningTime": "What time?",
        "NumberOfPeople": "For how many people?",
        "Email": "What email should I send results to?"
    }[slot_name]

def _close(sa, text):
    return {
        "sessionState": {
            "dialogAction": {"type": "Close"},
            "intent": {"name": sa.get("currentIntent","DiningSuggestionsIntent"), "state": "Fulfilled"},
            "sessionAttributes": sa
        },
        "messages": [{"contentType": "PlainText", "content": text}]
    }

def _elicit(sa, intent_name, slots_norm, slot_to_elicit, prompt_text):
    return {
        "sessionState": {
            "dialogAction": {"type": "ElicitSlot", "slotToElicit": slot_to_elicit},
            "intent": {"name": intent_name, "slots": slots_norm},
            "sessionAttributes": sa
        },
        "messages": [{"contentType": "PlainText", "content": prompt_text}]
    }

def handle_greeting(event):
    sa = event.get("sessionState", {}).get("sessionAttributes", {}) or {}
    return _close(sa, "Hi there, how can I help?")

def handle_thank_you(event):
    sa = event.get("sessionState", {}).get("sessionAttributes", {}) or {}
    return _close(sa, "You’re welcome!")

def handle_dining(event):
    ss = event.get("sessionState", {}) or {}
    sa = ss.get("sessionAttributes", {}) or {}
    intent = ss.get("intent") or {}
    slots = intent.get("slots", {}) or {}
    intent_name = intent.get("name", "DiningSuggestionsIntent")
    slot_to_elicit = (ss.get("dialogAction") or {}).get("slotToElicit")

    slots_norm = _merge_slots_with_memory(slots, sa)
    values = {name: _get_slot(slots_norm, name) for name in SLOT_ORDER}

    # remember values in sessionAttributes
    for name, v in values.items():
        if v is not None:
            sa[name] = str(v)

    # validate current elicit target if any
    if slot_to_elicit in SLOT_ORDER:
        v = values[slot_to_elicit]
        if slot_to_elicit == "NumberOfPeople":
            try:
                v_int = int(str(v).strip())
                if v_int < 1: raise ValueError()
                values["NumberOfPeople"] = v_int
                sa["NumberOfPeople"] = str(v_int)
                slots_norm["NumberOfPeople"] = _mk_scalar_slot(v_int)
            except Exception:
                return _elicit(sa, intent_name, slots_norm, "NumberOfPeople",
                               "Please provide a valid number of people.")
        elif slot_to_elicit == "Email":
            if not _is_email(v):
                return _elicit(sa, intent_name, slots_norm, "Email",
                               "Please provide a valid email address.")
        elif v in (None, ""):
            return _elicit(sa, intent_name, slots_norm, slot_to_elicit, _prompt_for(slot_to_elicit))

    # ask next missing
    for name in SLOT_ORDER:
        if values[name] in (None, ""):
            return _elicit(sa, intent_name, slots_norm, name, _prompt_for(name))

    # all collected → enqueue
    payload = {
        "location": values["Location"],
        "cuisine": values["Cuisine"],
        "time": values["DiningTime"],            # align with LF2 expectation if it reads 'time'
        "party_size": int(values["NumberOfPeople"]),
        "email": values["Email"],
        "request_id": event.get("sessionId"),
        "requested_at": datetime.datetime.utcnow().isoformat()
    }
    try:
        if SQS_URL:
            print(f"Enqueuing to {SQS_URL}: {payload}")
            sqs.send_message(QueueUrl=SQS_URL, MessageBody=json.dumps(payload))
        else:
            print("WARNING: REQUEST_QUEUE_URL/QUEUE_URL not set; skipping SQS send.")
    except Exception as e:
        print("SQS send failed:", repr(e))

    return _close(sa, f"Got it! I’ll email {values['Email']} some {values['Cuisine']} places in {values['Location']} for {values['NumberOfPeople']} at {values['DiningTime']} shortly.")

def lambda_handler(event, context):
    if not isinstance(event, dict) or "sessionState" not in event:
        return _close({}, "Invalid request to Lex hook.")
    name = event["sessionState"]["intent"]["name"]
    if name == "GreetingIntent":          return handle_greeting(event)
    if name == "ThankYouIntent":          return handle_thank_you(event)
    if name == "DiningSuggestionsIntent": return handle_dining(event)
    sa = event.get("sessionState", {}).get("sessionAttributes", {}) or {}
    return _close(sa, "Sorry, I didn’t understand that.")
