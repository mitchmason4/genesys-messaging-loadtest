#!/usr/bin/env python3
"""
webmsg_loadtest.py - ramp Genesys Cloud *Web Messaging* conversations into a deployment
(-> inbound message flow -> bot flow -> AVA) until something breaks, and report the RPM at which
it first fails and the error code.

Each "request" is one full guest session over the Web Messaging WebSocket:
    connect -> configureSession -> onMessage (customer text) -> wait for the bot's reply -> closeSession
so a new conversation (and AVA's first turn) is started per request. Because replies come back on the
same socket, AVA-side failures are seen directly: NO_REPLY, a fallback/error reply (--error-pattern),
or an explicit error frame with its code (e.g. 429).

No OAuth needed for deployments that don't require authentication.
Requires:  pip install websockets
"""
import argparse
import asyncio
import collections
import csv
import json
import os
import re
import ssl
import sys
import time
import uuid

try:
    import websockets
except ImportError:
    sys.exit("pip install websockets")

DEFAULT_MESSAGES = [
    "Hi, I'd like to order a coffee",
    "What kinds of drinks do you have?",
    "Can I get a large latte?",
    "What are your opening hours?",
    "I want to change my order",
    "Do you have anything dairy free?",
    "Where is my order?",
    "I'd like to talk to someone",
]


def tls_context():
    """python.org builds on macOS ship without CA certs; use certifi or the system bundle."""
    try:
        import certifi
        return ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        pass
    for f in ("/etc/ssl/cert.pem", "/opt/homebrew/etc/ca-certificates/cert.pem"):
        if os.path.exists(f):
            return ssl.create_default_context(cafile=f)
    return ssl.create_default_context()


def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def ms(x):
    return "-" if x is None else f"{x * 1000:.0f}ms"


class Fail(Exception):
    def __init__(self, label, detail=""):
        self.label, self.detail = label, detail


class Run:
    def __init__(self, a):
        self.a = a
        self.url = a.ws_url or f"wss://webmessaging.{a.domain}/v1?deploymentId={a.deployment_id}"
        self.err_re = re.compile(a.error_pattern, re.I) if a.error_pattern else None
        self.recs = collections.defaultdict(list)
        self.tasks = collections.defaultdict(list)
        self.seq = 0
        self.consec = 0
        self.abort = False
        self.sample = {}
        self.results = []

    # ---- frame helpers
    async def frames(self, ws, deadline):
        while True:
            left = deadline - time.time()
            if left <= 0:
                raise asyncio.TimeoutError()
            raw = await asyncio.wait_for(ws.recv(), left)
            try:
                f = json.loads(raw)
            except Exception:
                continue
            if self.a.probe:
                print("   <-", json.dumps(f)[:400], flush=True)
            if isinstance(f, dict):
                yield f

    @staticmethod
    def err_of(f):
        code, body = f.get("code"), f.get("body")
        if f.get("type") == "response" and isinstance(code, int) and code >= 400:
            return code, (body if isinstance(body, str) else json.dumps(body))[:200]
        return None

    # ---- one conversation
    async def session(self, step, n, text):
        a = self.a
        rec = {"n": n, "step": step, "ok": False, "label": "", "detail": "", "text": text,
               "t_connect": None, "t_session": None, "t_reply": None, "reply": None}
        token = str(uuid.uuid4())
        t0 = time.time()
        try:
            async with websockets.connect(self.url, origin=a.origin, open_timeout=15,
                                          max_size=None, ping_interval=20,
                                          ssl=tls_context() if self.url.startswith('wss') else None) as ws:
                rec["t_connect"] = time.time() - t0
                if a.probe:
                    print(f"   connected in {ms(rec['t_connect'])}", flush=True)
                await ws.send(json.dumps({"action": "configureSession", "deploymentId": a.deployment_id,
                                          "token": token}))
                if a.probe:
                    print("   -> configureSession", flush=True)
                try:
                    async for f in self.frames(ws, time.time() + 15):
                        e = self.err_of(f)
                        if e:
                            raise Fail(f"SESSION {e[0]}", e[1])
                        if f.get("class") == "SessionResponse" and (f.get("body") or {}).get("connected"):
                            break
                except asyncio.TimeoutError:
                    raise Fail("SESSION_TIMEOUT", "no SessionResponse in 15s")
                rec["t_session"] = time.time() - t0
                await ws.send(json.dumps({"action": "onMessage", "token": token,
                                          "message": {"type": "Text", "text": text}}))
                t_sent = time.time()
                if a.probe:
                    print(f"   -> onMessage {text!r}", flush=True)
                try:
                    async for f in self.frames(ws, t_sent + a.reply_timeout):
                        e = self.err_of(f)
                        if e:
                            raise Fail(f"SEND {e[0]}", e[1])
                        b = f.get("body")
                        if f.get("type") == "message" and isinstance(b, dict) \
                                and str(b.get("direction")).lower() == "outbound" \
                                and b.get("type") != "Event":
                            rec["t_reply"] = time.time() - t_sent
                            rec["reply"] = (b.get("text") or json.dumps(b.get("content") or b))[:300]
                            break
                except asyncio.TimeoutError:
                    raise Fail("NO_REPLY", f"no bot reply within {a.reply_timeout:g}s")
                if self.err_re and self.err_re.search(rec["reply"] or ""):
                    raise Fail("BOT_ERROR_REPLY", rec["reply"])
                rec["ok"] = True
                try:
                    await ws.send(json.dumps({"action": "closeSession", "token": token}))
                except Exception:
                    pass
        except Fail as f:
            rec["label"], rec["detail"] = f.label, f.detail
        except websockets.exceptions.InvalidStatus as e:
            rec["label"], rec["detail"] = f"WS_CONNECT HTTP {e.response.status_code}", ""
        except websockets.exceptions.ConnectionClosed as e:
            rec["label"] = f"WS_CLOSED {e.rcvd.code if e.rcvd else '?'}"
            rec["detail"] = (e.rcvd.reason if e.rcvd else "")[:200]
        except Exception as e:
            rec["label"], rec["detail"] = f"WS_CONNECT {type(e).__name__}", str(e)[:200]
        self.recs[step].append(rec)
        self.consec = 0 if rec["ok"] else self.consec + 1
        if self.consec >= a.abort_after:
            self.abort = True
        if not rec["ok"]:
            self.sample.setdefault(step, (rec["label"], rec["detail"]))

    # ---- ramp
    async def run_step(self, step, rpm):
        a = self.a
        total = max(1, round(rpm * a.step_seconds / 60))
        interval = 60.0 / rpm
        start = time.time()
        for i in range(total):
            due = start + i * interval
            while time.time() < due and not self.abort:
                await asyncio.sleep(min(0.05, max(0, due - time.time())))
            if self.abort:
                break
            self.seq += 1
            t = asyncio.create_task(self.session(step, self.seq, a.messages[self.seq % len(a.messages)]))
            self.tasks[step].append(t)

    def finalize(self, step, rpm):
        rs = self.recs[step]
        errs = collections.Counter(r["label"] for r in rs if not r["ok"])
        sent = len(rs)
        bad = sum(errs.values())
        s = {"step": step, "rpm": rpm, "sent": sent, "ok": sent - bad, "bad": bad,
             "fail_pct": round(100 * bad / sent, 1) if sent else 0.0, "errors": dict(errs),
             "connect_p95": pct([r["t_connect"] for r in rs if r["t_connect"] is not None], 95),
             "session_p95": pct([r["t_session"] for r in rs if r["t_session"] is not None], 95),
             "reply_p50": pct([r["t_reply"] for r in rs if r["t_reply"] is not None], 50),
             "reply_p95": pct([r["t_reply"] for r in rs if r["t_reply"] is not None], 95),
             "sample_error": self.sample.get(step),
             "sample_reply": next((r["reply"] for r in rs if r["reply"]), None)}
        s["failed"] = sent > 0 and s["fail_pct"] >= self.a.fail_pct
        return s

    def print_step(self, s):
        print(f"[{'FAIL' if s['failed'] else ' ok '}] step {s['step']:>2}  {s['rpm']:>5g} rpm  "
              f"sessions={s['sent']:<3} ok={s['ok']:<3} session_p95={ms(s['session_p95'])} "
              f"reply_p50={ms(s['reply_p50'])} reply_p95={ms(s['reply_p95'])}", flush=True)
        for k, v in sorted(s["errors"].items(), key=lambda kv: -kv[1]):
            print(f"          {v:>4} x {k}", flush=True)


def parse():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--deployment-id", required=True, help="Web Messaging deployment id")
    p.add_argument("--domain", default="mypurecloud.com", help="region domain (default mypurecloud.com)")
    p.add_argument("--ws-url", help="override the WebSocket URL (mock server)")
    p.add_argument("--origin", default="https://localhost", help="Origin header (needed if the deployment restricts domains)")
    p.add_argument("--probe", action="store_true", help="run ONE session and print every frame, then exit")
    p.add_argument("--start-rpm", type=float, default=5)
    p.add_argument("--step-rpm", type=float, default=5)
    p.add_argument("--max-rpm", type=float, default=20)
    p.add_argument("--step-seconds", type=float, default=60)
    p.add_argument("--fail-pct", type=float, default=1.0, help="step FAILS at >= this %% bad sessions (default 1)")
    p.add_argument("--keep-going", action="store_true")
    p.add_argument("--abort-after", type=int, default=10, help="stop after this many consecutive failed sessions")
    p.add_argument("--reply-timeout", type=float, default=30)
    p.add_argument("--error-pattern", help="regex; a reply matching it counts as a bot error")
    p.add_argument("--messages-file")
    p.add_argument("--out-dir", default="ava-loadtest-results")
    p.add_argument("--yes", action="store_true")
    a = p.parse_args()
    a.messages = DEFAULT_MESSAGES
    if a.messages_file:
        a.messages = [l.strip() for l in open(a.messages_file) if l.strip()] or DEFAULT_MESSAGES
    return a


async def amain(a):
    run = Run(a)
    if a.probe:
        print(f"PROBE: one session against {run.url}")
        await run.session(0, 1, a.messages[0])
        r = run.recs[0][0]
        print("RESULT:", "ok" if r["ok"] else f"{r['label']} {r['detail']}",
              "| reply:", r["reply"], flush=True)
        return 0 if r["ok"] else 1

    steps, r = [], a.start_rpm
    while r <= a.max_rpm + 1e-9:
        steps.append(r)
        r += a.step_rpm
    total = sum(max(1, round(x * a.step_seconds / 60)) for x in steps)
    print(f"Target : {run.url}")
    print(f"Ramp   : {steps[0]:g} -> {steps[-1]:g} rpm, +{a.step_rpm:g} every {a.step_seconds:g}s "
          f"({len(steps)} steps, ~{total} conversations, ~{len(steps) * a.step_seconds / 60:.0f} min + reply wait)")
    print("Signals: WebSocket connect/session errors, error frames (with code), NO_REPLY, "
          + ("bot error replies" if a.error_pattern else "(set --error-pattern to also flag fallback replies)"))
    print("Note   : every session opens a real conversation in the org and consumes AVA usage.")
    if not a.yes and input("Type 'yes' to start: ").strip().lower() != "yes":
        return 1

    pending, first_fail = {}, None

    def settle(force=False):
        nonlocal first_fail
        for step in sorted(list(pending)):
            if force or all(t.done() for t in run.tasks[step]):
                s = run.finalize(step, pending.pop(step))
                run.results.append(s)
                run.print_step(s)
                if s["failed"] and first_fail is None:
                    first_fail = s

    try:
        for i, rpm in enumerate(steps, 1):
            pending[i] = rpm
            await run.run_step(i, rpm)
            settle()
            if (first_fail or run.abort) and not a.keep_going:
                break
        allt = [t for ts in run.tasks.values() for t in ts if not t.done()]
        if allt:
            print(f"Waiting for {len(allt)} open sessions to finish...", flush=True)
            await asyncio.gather(*allt, return_exceptions=True)
        settle(force=True)
    except (KeyboardInterrupt, asyncio.CancelledError):
        print("\nInterrupted - finalizing.")
        settle(force=True)

    fails = [s for s in run.results if s["failed"]]
    clean = [s for s in run.results if not s["failed"]]
    print("\n" + "=" * 70)
    if fails:
        f = min(fails, key=lambda s: s["rpm"])
        last_ok = max((s["rpm"] for s in clean if s["rpm"] < f["rpm"]), default=None)
        print(f"FIRST FAILURE at {f['rpm']:g} rpm  ({f['fail_pct']}% bad of {f['sent']} sessions)")
        print(f"Highest clean step below it: {last_ok:g} rpm" if last_ok else
              "No clean step below it - the limit is at or below your start RPM.")
        print("Error codes at the failing step:")
        for k, v in sorted(f["errors"].items(), key=lambda kv: -kv[1]):
            print(f"   {v:>4} x {k}")
        if f["sample_error"]:
            print(f"Sample: {f['sample_error'][0]} - {f['sample_error'][1]}")
    else:
        top = max((s["rpm"] for s in clean), default=0)
        print(f"NO FAILURE up to {top:g} rpm (threshold {a.fail_pct}% bad per step).")
    outdir = os.path.join(a.out_dir, time.strftime("web-run-%Y%m%d-%H%M%S"))
    os.makedirs(outdir, exist_ok=True)
    print(f"Results: {outdir}")
    with open(os.path.join(outdir, "steps.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["step", "rpm", "sessions", "ok", "bad", "fail_pct", "failed", "session_p95_s",
                    "reply_p50_s", "reply_p95_s", "errors"])
        for s in run.results:
            w.writerow([s["step"], s["rpm"], s["sent"], s["ok"], s["bad"], s["fail_pct"], s["failed"],
                        s["session_p95"], s["reply_p50"], s["reply_p95"], json.dumps(s["errors"])])
    with open(os.path.join(outdir, "sessions.jsonl"), "w") as fh:
        for st in sorted(run.recs):
            for q in run.recs[st]:
                fh.write(json.dumps(q) + "\n")
    with open(os.path.join(outdir, "summary.json"), "w") as fh:
        json.dump({"args": {k: v for k, v in vars(a).items() if k != "messages"},
                   "first_failure": min(fails, key=lambda s: s["rpm"]) if fails else None,
                   "steps": run.results}, fh, indent=2, default=str)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(amain(parse())))
    except KeyboardInterrupt:
        sys.exit(130)
