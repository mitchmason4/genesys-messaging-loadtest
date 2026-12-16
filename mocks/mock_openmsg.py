#!/usr/bin/env python3
"""Local stand-in for Genesys Cloud, for testing openmsg_loadtest.py without touching a real org.

  --api-limit N   inbound POSTs per rolling 60s before returning 429 too.many.requests
  --ava-limit N   replies per rolling 60s the fake 'AVA' can serve; beyond it the reply is
                  an error text (or dropped with --drop)
  --webhook URL   where to POST the bot replies
"""
import argparse, json, threading, time, collections
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen

p = argparse.ArgumentParser()
p.add_argument("--port", type=int, default=8099)
p.add_argument("--api-limit", type=int, default=0)
p.add_argument("--ava-limit", type=int, default=0)
p.add_argument("--drop", action="store_true")
p.add_argument("--webhook")
a = p.parse_args()
api_hits, ava_hits, lock = collections.deque(), collections.deque(), threading.Lock()


def roll(dq, limit):
    now = time.time()
    with lock:
        while dq and dq[0] < now - 60:
            dq.popleft()
        if limit and len(dq) >= limit:
            return False
        dq.append(now)
        return True


def reply(cid, text):
    time.sleep(0.3)
    body = json.dumps({"id": "r", "direction": "Outbound", "type": "Text", "text": text,
                       "channel": {"to": {"id": cid}}}).encode()
    try:
        urlopen(Request(a.webhook, body, {"Content-Type": "application/json"}), timeout=5).read()
    except Exception as e:
        print("webhook failed", e)


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _send(self, st, obj, extra=None):
        b = json.dumps(obj).encode()
        self.send_response(st)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(b)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if self.path == "/oauth/token":
            return self._send(200, {"access_token": "t", "expires_in": 3600})
        if "/inbound/open/message" in self.path:
            if not roll(api_hits, a.api_limit):
                return self._send(429, {"message": "Rate limit exceeded the maximum.", "code": "too.many.requests",
                                        "status": 429}, {"Retry-After": "5"})
            cid = json.loads(raw)["channel"]["from"]["id"]
            if a.webhook:
                if roll(ava_hits, a.ava_limit):
                    threading.Thread(target=reply, args=(cid, "Hello! How can I help?"), daemon=True).start()
                elif not a.drop:
                    threading.Thread(target=reply, args=(cid, "Sorry, something went wrong."), daemon=True).start()
            return self._send(202, {"id": "m"})
        self._send(404, {"code": "not.found", "status": 404})

    def log_message(self, *x):
        pass


print(f"mock on :{a.port}")
ThreadingHTTPServer(("127.0.0.1", a.port), H).serve_forever()
