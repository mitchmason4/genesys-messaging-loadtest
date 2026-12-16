"""Parse a conversation transcript into the ordered list of CUSTOMER turns to replay. Stdlib only.

Accepted formats (detected automatically):
  * JSON  - a list of turns, or an object holding one under turns / messages / transcript / conversation /
            utterances / history. Each turn has a speaker (role, speaker, sender, participantPurpose,
            direction, ...) and text (text, content, message, body, ...); optional timestamp (ts, timestamp, ...).
            This includes Genesys transcript exports ({"turns": [{"role": "user", "text": "..."}]}).
  * CSV   - header row with a speaker column and a text column (optional timestamp column).
  * Text  - lines like "Customer: hello" / "Bot: hi" (also User/Caller/Agent/Assistant/AVA, optional
            [timestamp] prefix). Unlabelled lines continue the previous turn.
  * Plain - if no line carries a speaker label at all, every non-empty line is one customer turn.
"""
import csv
import datetime as dt
import io
import json
import re

MAX_BYTES = 1_000_000
MAX_CUSTOMER_TURNS = 50
MAX_TEXT = 4000

CUSTOMER = {"customer", "user", "caller", "client", "visitor", "human", "external", "inbound", "end_user",
            "enduser", "end user", "consumer", "guest", "me", "you", "contact", "participant"}
BOT = {"agent", "bot", "assistant", "ava", "system", "internal", "outbound", "workflow", "acd", "virtual agent",
       "virtualagent", "va", "ai", "ivr", "model", "chatbot", "advisor", "rep", "representative"}
ROLE_KEYS = ("role", "speaker", "sender", "participantpurpose", "participant_purpose", "purpose", "direction",
             "from", "author", "party", "type")
TEXT_KEYS = ("text", "content", "message", "body", "utterance", "value", "transcript")
TS_KEYS = ("ts", "timestamp", "time", "created_at", "createdat", "datecreated", "date")
LIST_KEYS = ("turns", "messages", "transcript", "conversation", "utterances", "history", "items", "entries")


class TranscriptError(ValueError):
    pass


def _role(v):
    if not isinstance(v, str):
        return None
    k = v.strip().lower().replace("-", " ")
    if k in CUSTOMER:
        return "customer"
    if k in BOT:
        return "bot"
    return None


def _ts(v):
    if isinstance(v, (int, float)):
        return float(v) / (1000.0 if v > 1e11 else 1.0)
    if isinstance(v, str):
        try:
            return dt.datetime.fromisoformat(v.strip().replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


def _pick(d, keys):
    low = {str(k).lower(): v for k, v in d.items()}
    for k in keys:
        if k in low and low[k] not in (None, ""):
            return low[k]
    return None


def _finish(items, fmt):
    """items: [{'role','text','ts'}] in order -> result dict."""
    cust, prev_ts, seen_roles = [], None, set()
    for it in items:
        txt = (it["text"] or "").strip()
        if txt and it["role"]:
            seen_roles.add(it["role"])
        if it["role"] == "customer" and txt:
            gap = None
            if it["ts"] is not None and prev_ts is not None and it["ts"] >= prev_ts:
                gap = min(30.0, max(0.5, it["ts"] - prev_ts))
            cust.append({"text": txt[:MAX_TEXT], "delay": gap})
        if it["ts"] is not None:
            prev_ts = it["ts"]
    if not cust:
        raise TranscriptError("No customer turns found in the transcript.")
    if len(cust) > MAX_CUSTOMER_TURNS:
        raise TranscriptError(f"{len(cust)} customer turns found; the limit is {MAX_CUSTOMER_TURNS}.")
    cust[0]["delay"] = None
    return {"format": fmt, "customer_turns": cust,
            "total_turns": len([i for i in items if (i["text"] or "").strip()])}


def _from_dict_items(lst, fmt):
    items, unknown = [], set()
    for t in lst:
        if not isinstance(t, dict):
            continue
        rv = _pick(t, ROLE_KEYS)
        text = _pick(t, TEXT_KEYS)
        if not isinstance(text, str):
            continue
        role = _role(rv)
        if role is None:
            if rv is not None:
                unknown.add(str(rv))
            continue
        items.append({"role": role, "text": text, "ts": _ts(_pick(t, TS_KEYS))})
    if not items:
        hint = f" Unrecognised speaker labels: {', '.join(sorted(unknown)[:6])}." if unknown else ""
        raise TranscriptError("Could not tell which turns are the customer's." + hint +
                              " Use labels such as user/customer/caller and agent/bot.")
    return _finish(items, fmt)


def _parse_json(raw):
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError as e:
        raise TranscriptError(f"Not valid JSON: {e}")
    if isinstance(obj, dict):
        low = {k.lower(): v for k, v in obj.items()}
        for k in LIST_KEYS:
            if isinstance(low.get(k), list):
                obj = low[k]
                break
        else:
            raise TranscriptError("JSON object has no list of turns (expected turns / messages / transcript ...).")
    if not isinstance(obj, list):
        raise TranscriptError("JSON must be a list of turns or an object containing one.")
    if obj and all(isinstance(x, str) for x in obj):
        return _finish([{"role": "customer", "text": x, "ts": None} for x in obj], "json-strings")
    return _from_dict_items(obj, "json")


def _parse_csv(raw):
    rows = list(csv.DictReader(io.StringIO(raw)))
    if not rows:
        raise TranscriptError("CSV has no rows.")
    return _from_dict_items(rows, "csv")


LABEL = re.compile(r"^\s*(?:\[[^\]]{1,40}\]\s*|\(\d{1,2}:\d{2}(?::\d{2})?\)\s*|\d{1,2}:\d{2}(?::\d{2})?\s*)?"
                   r"\**([A-Za-z][A-Za-z _-]{0,24}?)\**\s*:\s*(.*)$")


def _parse_text(raw):
    items, labelled = [], False
    for line in raw.splitlines():
        if not line.strip():
            continue
        m = LABEL.match(line)
        role = _role(m.group(1)) if m else None
        if role:
            labelled = True
            items.append({"role": role, "text": m.group(2).strip(), "ts": None})
        elif items and labelled:
            items[-1]["text"] += " " + line.strip()
        else:
            items.append({"role": None, "text": line.strip(), "ts": None})
    if not labelled:
        return _finish([{"role": "customer", "text": i["text"], "ts": None} for i in items], "plain-lines")
    return _finish([i for i in items if i["role"]], "labelled-text")


def parse_transcript(name, raw):
    if isinstance(raw, bytes):
        if len(raw) > MAX_BYTES:
            raise TranscriptError("File is larger than 1 MB.")
        raw = raw.decode("utf-8-sig", errors="replace")
    if len(raw) > MAX_BYTES:
        raise TranscriptError("File is larger than 1 MB.")
    s = raw.lstrip()
    lower = (name or "").lower()
    if lower.endswith(".csv"):
        return _parse_csv(raw)
    if lower.endswith(".json"):
        return _parse_json(raw)
    if s.startswith("[") or s.startswith("{"):
        try:
            return _parse_json(raw)
        except TranscriptError:
            pass  # e.g. a text line that starts with "[10:01]"
    return _parse_text(raw)


def load_script(path):
    """Read a transcript file; return (display name, [{'text','delay'}...])."""
    with open(path, "rb") as fh:
        res = parse_transcript(path, fh.read())
    return res["customer_turns"]
