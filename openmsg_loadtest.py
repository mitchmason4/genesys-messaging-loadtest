#!/usr/bin/env python3
"""
openmsg_loadtest.py - ramp inbound messages into a Genesys Cloud Open Messaging
integration (-> inbound message flow -> bot flow -> AVA) until something breaks,
and report the RPM at which it first fails and the error code(s).

Stdlib only (Python 3.9+).

Each request is a brand-new customer (unique from.id), so every message starts a
new conversation and triggers AVA's first turn.

Two failure signals:
  1. INGRESS  - the HTTP response to the inbound POST (429 too.many.requests, 5xx, 401, ...).
                Always on.
  2. REPLY    - the bot's reply arriving at the integration's outbound webhook.
                Optional (--webhook-port). The inbound POST only returns 202 "accepted";
                an AVA-side limit shows up as a missing reply or a fallback/error reply,
                NOT as an HTTP error. Without --webhook-port you only see platform limits.

Credentials: GC_CLIENT_ID / GC_CLIENT_SECRET env vars (OAuth client-credentials grant).
"""
import argparse
import base64
import collections
import csv
import datetime as dt
import http.client
import json
import os
import re
import ssl
import sys
import threading
import time
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from report import write_report  # noqa: E402
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DEFAULT_MESSAGES = [
    "Hi, I need help with my account",
    "I'd like to check on the status of my claim",
    "Can you tell me what your business hours are?",
    "I want to update my mailing address",
    "I need to speak to someone about a billing question",
    "How do I reset my password?",
    "What's the status of my order?",
    "I was charged twice this month",
]


# --------------------------------------------------------------------------- http
def tls_context():
    """python.org builds on macOS ship without CA certs; fall back to certifi / system bundle."""
    try:
        import certifi
        return ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        pass
    for f in ("/etc/ssl/cert.pem", "/opt/homebrew/etc/ca-certificates/cert.pem"):
        if os.path.exists(f):
            return ssl.create_default_context(cafile=f)
    return ssl.create_default_context()


class Http:
    """Thread-local keep-alive connections."""

    def __init__(self, base_url, timeout=30):
        u = urllib.parse.urlparse(base_url)
        self.https = u.scheme == "https"
        self.host = u.hostname
        self.port = u.port or (443 if self.https else 80)
        self.prefix = u.path.rstrip("/")
        self.timeout = timeout
        self.local = threading.local()

    def _new(self):
        if self.https:
            return http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout,
                                               context=tls_context())
        return http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)

    def request(self, method, path, body=None, headers=None):
        headers = dict(headers or {})
        data = None
        if body is not None:
            data = body if isinstance(body, (bytes, str)) else json.dumps(body)
            if isinstance(data, str):
                data = data.encode()
            headers.setdefault("Content-Type", "application/json")
        conn = getattr(self.local, "conn", None)
        reused = conn is not None
        if conn is None:
            conn = self.local.conn = self._new()
        try:
            conn.request(method, self.prefix + path, body=data, headers=headers)
            r = conn.getresponse()
            payload = r.read()
        except (http.client.HTTPException, OSError):
            conn.close()
            self.local.conn = None
            if not reused:
                raise
            # stale keep-alive connection: retry once on a fresh one
            conn = self.local.conn = self._new()
            conn.request(method, self.prefix + path, body=data, headers=headers)
            r = conn.getresponse()
            payload = r.read()
        return r.status, {k.lower(): v for k, v in r.getheaders()}, payload


class Token:
    def __init__(self, login_url, cid, secret):
        self.login = Http(login_url)
        self.auth = "Basic " + base64.b64encode(f"{cid}:{secret}".encode()).decode()
        self.lock = threading.Lock()
        self.value = None
        self.expires = 0

    def get(self, force=False):
        with self.lock:
            if force or not self.value or time.time() > self.expires - 60:
                st, _, body = self.login.request(
                    "POST", "/oauth/token",
                    body="grant_type=client_credentials",
                    headers={"Authorization": self.auth,
                             "Content-Type": "application/x-www-form-urlencoded"})
                if st != 200:
                    raise SystemExit(f"OAuth token request failed: HTTP {st} {body[:300]!r}")
                j = json.loads(body)
                self.value = j["access_token"]
                self.expires = time.time() + int(j.get("expires_in", 86400))
            return self.value


# --------------------------------------------------------------------------- webhook
class ReplyCollector:
    """Receives the integration's outbound webhook; first reply per customer id wins."""

    def __init__(self, port):
        self.replies = {}  # customer id -> (t, text)
        self.hits = 0
        self.lock = threading.Lock()
        outer = self

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n) if n else b""
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()
                try:
                    p = json.loads(raw)
                except Exception:
                    return
                for m in (p if isinstance(p, list) else [p]):
                    outer._ingest(m)

            do_PUT = do_POST

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("0.0.0.0", port), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def _ingest(self, m):
        if not isinstance(m, dict):
            return
        with self.lock:
            self.hits += 1
        if str(m.get("direction", "Outbound")).lower() != "outbound":
            return
        text = m.get("text") or ""
        if not text and not m.get("content"):
            return  # receipts / typing events
        to = ((m.get("channel") or {}).get("to") or {}).get("id")
        if to:
            with self.lock:
                self.replies.setdefault(to, (time.time(), text))

    def get(self, cid):
        with self.lock:
            return self.replies.get(cid)


# --------------------------------------------------------------------------- stats
def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def ms(x):
    return "-" if x is None else f"{x * 1000:.0f}ms"


class Run:
    def __init__(self, a):
        self.a = a
        self.http = Http(a.api_url)
        self.token = Token(a.login_url, a.client_id, a.client_secret)
        self.collector = ReplyCollector(a.webhook_port) if a.webhook_port else None
        self.err_re = re.compile(a.error_pattern, re.I) if a.error_pattern else None
        self.messages = a.messages
        self.run_id = uuid.uuid4().hex[:8]
        self.path = f"/api/v2/conversations/messages/{a.integration_id}/inbound/open/message"
        self.seq = 0
        self.lock = threading.Lock()
        self.reqs = collections.defaultdict(list)   # step -> [req dict]
        self.consec_err = 0
        self.abort = threading.Event()
        self.results = []   # finalized step summaries
        self.sample_err = {}  # step -> (status, body)

    # ---- one request
    def send(self, step, scheduled):
        a = self.a
        with self.lock:
            self.seq += 1
            n = self.seq
        cid = f"lt-{self.run_id}-{n}@loadtest.invalid"
        body = {
            "id": str(uuid.uuid4()),
            "channel": {
                "platform": "Open", "type": "Private",
                "messageId": str(uuid.uuid4()),
                "to": {"id": a.to_id},
                "from": {"nickname": f"loadtest-{n}", "id": cid, "idType": "Email",
                         "firstName": "Load", "lastName": "Test"},
                "time": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            },
            "type": "Text",
            "text": self.messages[n % len(self.messages)],
            "direction": "Inbound",
        }
        rec = {"n": n, "cid": cid, "step": step, "lag": 0.0,
               "status": 0, "code": "", "latency": None, "retry_after": None}
        t0 = time.perf_counter()
        rec["lag"] = max(0.0, time.time() - scheduled)
        rec["t_send"] = time.time()
        try:
            for attempt in (0, 1):
                st, hdr, raw = self.http.request(
                    "POST", self.path, body,
                    {"Authorization": "Bearer " + self.token.get(force=attempt == 1)})
                if st != 401:
                    break
            rec["status"] = st
            rec["latency"] = time.perf_counter() - t0
            rec["retry_after"] = hdr.get("retry-after")
            if not (200 <= st < 300):
                try:
                    j = json.loads(raw)
                    rec["code"] = str(j.get("code") or j.get("status") or "")
                    rec["message"] = str(j.get("message", ""))[:200]
                except Exception:
                    rec["code"] = ""
                    rec["message"] = raw[:200].decode(errors="replace")
                self.sample_err.setdefault(step, (st, raw[:300].decode(errors="replace")))
        except Exception as e:  # network-level failure
            rec["code"] = type(e).__name__
            rec["message"] = str(e)[:200]
            rec["latency"] = time.perf_counter() - t0
        ok = 200 <= rec["status"] < 300
        with self.lock:
            self.reqs[step].append(rec)
            self.consec_err = 0 if ok else self.consec_err + 1
            if self.consec_err >= a.abort_after:
                self.abort.set()

    # ---- step
    def run_step(self, step, rpm, pool):
        a = self.a
        total = max(1, round(rpm * a.step_seconds / 60))
        interval = 60.0 / rpm
        start = time.time()
        futs = []
        for i in range(total):
            due = start + i * interval
            while True:
                d = due - time.time()
                if d <= 0 or self.abort.is_set():
                    break
                time.sleep(min(d, 0.05))
            if self.abort.is_set():
                break
            futs.append(pool.submit(self.send, step, due))
        for f in futs:
            f.result()
        self.step_end = time.time()

    # ---- verdict
    def finalize(self, step, rpm, now=None):
        a = self.a
        rs = self.reqs[step]
        sent = len(rs)
        errs = collections.Counter()
        lat = [r["latency"] for r in rs if r["latency"] is not None]
        ok = [r for r in rs if 200 <= r["status"] < 300]
        for r in rs:
            if not (200 <= r["status"] < 300):
                errs[f"HTTP {r['status']} {r['code']}".strip() if r["status"]
                     else f"NETWORK {r['code']}"] += 1
        replied = missing = bot_err = 0
        rlat = []
        if self.collector:
            for r in ok:
                got = self.collector.get(r["cid"])
                if got and got[0] - r["t_send"] <= a.reply_timeout:
                    replied += 1
                    rlat.append(got[0] - r["t_send"])
                    if self.err_re and self.err_re.search(got[1]):
                        bot_err += 1
                else:
                    missing += 1
            if missing:
                errs[f"NO_REPLY within {a.reply_timeout:g}s"] += missing
            if bot_err:
                errs[f"BOT_ERROR_REPLY /{a.error_pattern}/"] += bot_err
        bad = sum(errs.values())
        lags = [r["lag"] for r in rs]
        s = {
            "step": step, "rpm": rpm, "sent": sent, "http_ok": len(ok),
            "errors": dict(errs), "bad": bad,
            "fail_pct": round(100 * bad / sent, 1) if sent else 0.0,
            "p50": pct(lat, 50), "p95": pct(lat, 95),
            "replied": replied if self.collector else None,
            "no_reply": missing if self.collector else None,
            "reply_p50": pct(rlat, 50), "reply_p95": pct(rlat, 95),
            "client_lag_p95": pct(lags, 95),
            "sample_error": self.sample_err.get(step),
        }
        s["failed"] = sent > 0 and s["fail_pct"] >= a.fail_pct
        return s

    def print_step(self, s):
        flag = "FAIL" if s["failed"] else " ok "
        line = (f"[{flag}] step {s['step']:>2}  {s['rpm']:>5} rpm  sent={s['sent']:<4} "
                f"http_ok={s['http_ok']:<4} p50={ms(s['p50'])} p95={ms(s['p95'])}")
        if s["replied"] is not None:
            line += f"  replied={s['replied']}/{s['http_ok']} reply_p95={ms(s['reply_p95'])}"
        print(line, flush=True)
        for k, v in sorted(s["errors"].items(), key=lambda kv: -kv[1]):
            print(f"          {v:>4} x {k}", flush=True)
        if s["client_lag_p95"] and s["client_lag_p95"] > 1.0:
            print(f"          ! client send lag p95={s['client_lag_p95']:.1f}s - this machine could not "
                  f"keep up at this rate; raise --workers or run from a bigger box", flush=True)


# --------------------------------------------------------------------------- main
def parse():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--integration-id", required=True, help="Open Messaging integration id")
    p.add_argument("--domain", default=os.getenv("GC_DOMAIN", "mypurecloud.com"),
                   help="Genesys region domain, e.g. usw2.pure.cloud, mypurecloud.com (default mypurecloud.com)")
    p.add_argument("--api-url", help="override API base URL (e.g. mock server)")
    p.add_argument("--login-url", help="override login base URL (e.g. mock server)")
    p.add_argument("--to-id", help="channel.to.id (default: the integration id)")
    p.add_argument("--start-rpm", type=float, default=10)
    p.add_argument("--max-rpm", type=float, required=True, help="stop ramping here")
    p.add_argument("--step-rpm", type=float, default=10, help="RPM added per step")
    p.add_argument("--step-seconds", type=float, default=60, help="duration of each step (>=60 recommended)")
    p.add_argument("--fail-pct", type=float, default=1.0,
                   help="a step FAILS when >= this %% of its requests are bad (default 1)")
    p.add_argument("--keep-going", action="store_true", help="don't stop at the first failing step")
    p.add_argument("--abort-after", type=int, default=15,
                   help="abort the step after this many consecutive HTTP errors (default 15)")
    p.add_argument("--workers", type=int, default=100, help="max concurrent in-flight requests")
    p.add_argument("--messages-file", help="one customer utterance per line (default: built-in set)")
    p.add_argument("--webhook-port", type=int,
                   help="listen for the integration's outbound webhook to verify bot replies "
                        "(expose via a tunnel and set it as the integration's outbound URL)")
    p.add_argument("--reply-timeout", type=float, default=30, help="seconds to wait for a bot reply")
    p.add_argument("--error-pattern", help="regex; a reply matching it counts as a bot error "
                                           "(e.g. 'something went wrong|technical difficult')")
    p.add_argument("--out-dir", default="ava-loadtest-results")
    p.add_argument("--yes", action="store_true", help="skip the confirmation prompt")
    a = p.parse_args()
    a.api_url = a.api_url or f"https://api.{a.domain}"
    a.login_url = a.login_url or f"https://login.{a.domain}"
    a.to_id = a.to_id or a.integration_id
    a.client_id = os.getenv("GC_CLIENT_ID")
    a.client_secret = os.getenv("GC_CLIENT_SECRET")
    if not (a.client_id and a.client_secret):
        p.error("set GC_CLIENT_ID and GC_CLIENT_SECRET")
    a.messages = DEFAULT_MESSAGES
    if a.messages_file:
        a.messages = [l.strip() for l in open(a.messages_file) if l.strip()] or DEFAULT_MESSAGES
    if a.start_rpm <= 0 or a.step_rpm <= 0 or a.max_rpm < a.start_rpm:
        p.error("need 0 < start-rpm <= max-rpm and step-rpm > 0")
    return a


def main():
    a = parse()
    steps, r = [], a.start_rpm
    while r <= a.max_rpm + 1e-9:
        steps.append(r)
        r += a.step_rpm
    total = sum(max(1, round(x * a.step_seconds / 60)) for x in steps)
    print(f"Target : {a.api_url}  integration={a.integration_id}")
    print(f"Ramp   : {steps[0]:g} -> {steps[-1]:g} rpm, +{a.step_rpm:g} every {a.step_seconds:g}s "
          f"({len(steps)} steps, ~{total} conversations, ~{len(steps) * a.step_seconds / 60:.0f} min)")
    print(f"Signals: HTTP status" + (f" + bot replies via webhook :{a.webhook_port}" if a.webhook_port
                                     else " only (no --webhook-port: AVA-side limits will NOT be detected)"))
    print("Note   : every message opens a real conversation in the org and consumes AVA usage.")
    if not a.yes and input("Type 'yes' to start: ").strip().lower() != "yes":
        return 1

    run = Run(a)
    run.token.get()
    started = time.time()
    outdir = os.path.join(a.out_dir, time.strftime("run-%Y%m%d-%H%M%S"))
    os.makedirs(outdir, exist_ok=True)
    pending = []  # steps awaiting reply verdict: (step, rpm, last_send)
    first_fail = None

    def settle(force=False):
        nonlocal first_fail
        for item in list(pending):
            step, rpm, last = item
            if force or time.time() >= last + a.reply_timeout + 1:
                pending.remove(item)
                s = run.finalize(step, rpm)
                run.results.append(s)
                run.print_step(s)
                if s["failed"] and first_fail is None:
                    first_fail = s

    pool = ThreadPoolExecutor(max_workers=a.workers)
    try:
        for i, rpm in enumerate(steps, 1):
            run.run_step(i, rpm, pool)
            if run.collector:
                http_bad = sum(1 for q in run.reqs[i] if not 200 <= q["status"] < 300)
                print(f"[ .. ] step {i:>2}  {rpm:>5g} rpm  sent={len(run.reqs[i])} http_errors={http_bad} "
                      f"(reply check pending)", flush=True)
                pending.append((i, rpm, run.step_end))
            else:
                pending.append((i, rpm, 0))
            settle()
            if (first_fail or run.abort.is_set()) and not a.keep_going:
                break
        if pending:
            if run.collector:
                wait = max(p[2] for p in pending) + a.reply_timeout + 1 - time.time()
                if wait > 0:
                    print(f"Waiting {wait:.0f}s for outstanding bot replies...", flush=True)
                    time.sleep(wait)
            settle(force=True)
    except KeyboardInterrupt:
        print("\nInterrupted - finalizing.", flush=True)
        settle(force=True)
    finally:
        pool.shutdown(wait=False, cancel_futures=True)

    # ---------------------------------------------------------------- report
    clean = [s for s in run.results if not s["failed"]]
    fails = [s for s in run.results if s["failed"]]
    print("\n" + "=" * 70)
    if fails:
        f = min(fails, key=lambda s: s["rpm"])
        last_ok = max((s["rpm"] for s in clean if s["rpm"] < f["rpm"]), default=None)
        print(f"FIRST FAILURE at {f['rpm']:g} rpm  ({f['fail_pct']}% bad of {f['sent']})")
        print(f"Highest clean step below it: {last_ok:g} rpm" if last_ok else
              "No clean step below it - the limit is at or below your start RPM.")
        print("Error codes at the failing step:")
        for k, v in sorted(f["errors"].items(), key=lambda kv: -kv[1]):
            print(f"   {v:>4} x {k}")
        if f["sample_error"]:
            print(f"Sample response: HTTP {f['sample_error'][0]} {f['sample_error'][1]}")
        if any("NO_REPLY" in k or "BOT_ERROR" in k for k in f["errors"]) and not any(
                k.startswith("HTTP") for k in f["errors"]):
            print("Note: HTTP was clean - the failure is downstream (bot flow / AVA), not the messaging API.")
    else:
        top = max((s["rpm"] for s in clean), default=0)
        print(f"NO FAILURE up to {top:g} rpm (threshold {a.fail_pct}% bad per step).")
        if not a.webhook_port:
            print("Caveat: without --webhook-port only messaging-API limits are visible.")
    print(f"Results: {outdir}")

    with open(os.path.join(outdir, "steps.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["step", "rpm", "sent", "http_ok", "bad", "fail_pct", "failed", "p50_s", "p95_s",
                    "replied", "no_reply", "reply_p50_s", "reply_p95_s", "errors"])
        for s in run.results:
            w.writerow([s["step"], s["rpm"], s["sent"], s["http_ok"], s["bad"], s["fail_pct"], s["failed"],
                        s["p50"], s["p95"], s["replied"], s["no_reply"], s["reply_p50"], s["reply_p95"],
                        json.dumps(s["errors"])])
    with open(os.path.join(outdir, "requests.jsonl"), "w") as fh:
        for st in sorted(run.reqs):
            for q in run.reqs[st]:
                fh.write(json.dumps(q) + "\n")
    with open(os.path.join(outdir, "summary.json"), "w") as fh:
        json.dump({"args": {k: v for k, v in vars(a).items() if k not in ("client_secret", "messages")},
                   "first_failure": min(fails, key=lambda s: s["rpm"]) if fails else None,
                   "steps": run.results}, fh, indent=2, default=str)
    write_report(os.path.join(outdir, "report.html"), "open",
                 {k: v for k, v in vars(a).items() if k not in ("client_secret", "messages")},
                 run.results, started)
    print(f"Report : {os.path.join(outdir, 'report.html')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
