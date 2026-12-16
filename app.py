#!/usr/bin/env python3
"""
Local configuration page for the Genesys messaging load test.

    python3 app.py            # then open http://127.0.0.1:8765  (opens automatically)

Fill in the form, press Start, watch progress, then open the HTML report it writes.
Runs entirely on your machine (binds to 127.0.0.1 only). Stdlib only; the Web Messaging
test additionally needs `pip install websockets`.
"""
import argparse
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import threading
import time
import shutil
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from transcript import parse_transcript, TranscriptError  # noqa: E402
RESULTS = os.path.join(HERE, "ava-loadtest-results")
TOKEN = secrets.token_urlsafe(24)
ID_RE = re.compile(r"^[A-Za-z0-9._-]{4,80}$")
DOMAIN_RE = re.compile(r"^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$")

PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Messaging load test</title>
<style>
:root{--bg:#fff;--fg:#1d2230;--mut:#5d6578;--card:#f5f6f9;--line:#d5d9e3;--acc:#2b5fd9;--accfg:#fff;--bad:#cc3b3b;--ok:#2f8f5b}
@media (prefers-color-scheme:dark){:root{--bg:#14171f;--fg:#e6e9f2;--mut:#9aa3b8;--card:#1d212c;--line:#2e3445;--acc:#6d95ff;--accfg:#0b1020;--bad:#ff6b6b;--ok:#4cc38a}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:16px/1.5 system-ui,-apple-system,Segoe UI,sans-serif}
main{max-width:760px;margin:0 auto;padding:26px 16px 60px}h1{font-size:24px;margin:0 0 4px}.sub{color:var(--mut);margin:0 0 20px}
fieldset{border:1px solid var(--line);border-radius:8px;margin:0 0 16px;padding:14px 16px;background:var(--card)}
legend{font-weight:600;padding:0 6px}label{display:block;font-size:14px;color:var(--mut);margin:10px 0 3px}
input,select,textarea{width:100%;padding:8px 10px;border:1px solid var(--line);border-radius:6px;background:var(--bg);color:var(--fg);font:inherit}
.row{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px}.hint{font-size:13px;color:var(--mut);margin:4px 0 0}
.chk{display:flex;gap:10px;align-items:flex-start;font-size:15px;color:var(--fg)}.chk input{width:auto;margin-top:5px}
button{font:inherit;padding:10px 20px;border-radius:7px;border:1px solid var(--line);background:var(--card);color:var(--fg);cursor:pointer}
button.p{background:var(--acc);color:var(--accfg);border-color:var(--acc);font-weight:600}button:disabled{opacity:.45;cursor:not-allowed}
.est{font-size:14px;color:var(--mut);margin:10px 0}pre{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:12px;max-height:340px;overflow:auto;font-size:13px;white-space:pre-wrap}
.err{color:var(--bad)}.done a{font-weight:600;color:var(--acc)}.banner{border:1px solid var(--bad);color:var(--bad);border-radius:8px;padding:8px 12px;margin-bottom:14px;display:none}
details{margin-top:10px}summary{cursor:pointer;color:var(--mut);font-size:14px}.hide{display:none}
</style></head><body><main>
<h1>Messaging load test</h1>
<p class="sub">Ramps conversations up to a target rate and reports where it first fails. Runs on your machine.</p>
<div id="banner" class="banner"></div>
<form id="f" autocomplete="off">
<fieldset><legend>Target</legend>
<label for="channel">Channel</label>
<select id="channel"><option value="web">Web Messaging (deployment)</option><option value="open">Open Messaging (integration)</option></select>
<label for="target" id="targetLabel">Deployment ID</label><input id="target" placeholder="e.g. a0e46c1d-9d9d-41b1-a73e-197354e46c14" required>
<label for="domain">Region</label>
<input id="domain" list="regions" value="mypurecloud.com"><datalist id="regions"><option>mypurecloud.com</option><option>usw2.pure.cloud</option><option>mypurecloud.ie</option><option>mypurecloud.de</option><option>mypurecloud.com.au</option><option>mypurecloud.jp</option><option>cac1.pure.cloud</option><option>euw2.pure.cloud</option><option>aps1.pure.cloud</option><option>apne2.pure.cloud</option><option>sae1.pure.cloud</option><option>mec1.pure.cloud</option><option>euc2.pure.cloud</option></datalist>
<p class="hint">The domain you sign in to Genesys Cloud on (<code>mypurecloud.com</code> is the US East region).</p>
<div id="openOnly" class="hide">
<div class="row"><div><label for="cid">OAuth client ID</label><input id="cid" autocomplete="off"></div>
<div><label for="csec">OAuth client secret</label><input id="csec" type="password" autocomplete="new-password"></div></div>
<p class="hint">Client Credentials grant with <code>conversation:message:create</code>. Held in memory only; passed to the test as environment variables, never written to disk.</p></div>
</fieldset>
<fieldset><legend>Ramp</legend>
<div class="row">
<div><label for="start">Start (per minute)</label><input id="start" type="number" min="1" value="20"></div>
<div><label for="step">Add each step</label><input id="step" type="number" min="1" value="20"></div>
<div><label for="max">Stop at (per minute)</label><input id="max" type="number" min="1" value="200"></div>
<div><label for="secs">Seconds per step</label><input id="secs" type="number" min="5" value="30"></div></div>
<div class="est" id="est"></div>
</fieldset>
<fieldset id="scriptFs"><legend>Conversation script (optional)</legend>
<label for="files">Upload a transcript</label>
<input id="files" type="file" accept=".json,.csv,.txt,.md,.log" multiple>
<p class="hint">Each test conversation replays the <b>customer's</b> messages from the transcript, one at a time, waiting for the bot's reply before sending the next. This matters when limits depend on what the flow does on later turns. Formats: Genesys transcript JSON, other JSON, CSV, or text lines like <code>Customer: ...</code> / <code>Bot: ...</code>. Several files are used in rotation. With no upload, each conversation sends one message.</p>
<div id="parsed"></div>
<div class="row" id="timing"><div><label for="delay">Pause between turns (seconds)</label><input id="delay" type="number" min="0" step="0.5" value="1"></div>
<div><label class="chk" style="margin-top:28px"><input type="checkbox" id="rec"><span>Use the transcript's own timing (max 30 s)</span></label></div></div>
</fieldset>
<fieldset><legend>What counts as a failure</legend>
<div class="row">
<div><label for="failpct">A step fails at % bad</label><input id="failpct" type="number" min="0.1" step="0.1" value="1"></div>
<div><label for="rto">Wait for a reply (seconds)</label><input id="rto" type="number" min="1" value="30"></div></div>
<p class="hint">A conversation is bad if there is an error, the connection is refused or dropped, or no reply arrives in time.</p>
<details><summary>Optional settings</summary>
<label for="pat">Also flag replies matching this text (regex)</label><input id="pat" placeholder="e.g. something went wrong|try again later">
<p class="hint">Leave blank to ignore what the bot says.</p>
<label for="msgs">Customer messages (one per line, blank for a built-in set)</label><textarea id="msgs" rows="4"></textarea>
<label for="url1" id="url1l">WebSocket URL override</label><input id="url1" placeholder="leave blank unless testing against a mock">
<div id="url2w" class="hide"><label for="url2">Login URL override</label><input id="url2"></div>
</details></fieldset>
<fieldset><label class="chk"><input type="checkbox" id="ack"><span>I understand this creates real conversations in my Genesys Cloud organisation, uses real bot/AI capacity, and may trigger rate limits for other users. I am authorised to test this system.</span></label></fieldset>
<button class="p" id="go" type="submit" disabled>Start test</button> <button type="button" id="stop" class="hide">Stop</button>
<p id="err" class="err" style="display:none;margin-top:12px"></p>
</form>
<h2 id="outh" class="hide" style="font-size:18px;margin-top:28px">Progress</h2><pre id="out" class="hide"></pre><div id="done" class="done"></div>
<script>
const TOKEN="__TOKEN__",$=id=>document.getElementById(id);let timer=null,BAD=false;
function showErr(m){const e=$("err");e.textContent=m;e.style.display=m?"block":"none";if(m)e.scrollIntoView({block:"center"})}
async function api(path,opt){try{return await fetch(path,opt)}catch(x){showErr("Can't reach this page's local server. Is `python3 app.py` still running? Restart it, reload this page and try again.");throw x}}
function est(){const s=+$("start").value,st=+$("step").value,m=+$("max").value,sec=+$("secs").value;if(!(s>0&&st>0&&m>=s&&sec>0)){$("est").textContent="Check the ramp numbers.";return false}
let n=0,steps=0;for(let r=s;r<=m+1e-9;r+=st){n+=Math.max(1,Math.round(r*sec/60));steps++}
$("est").textContent=`${steps} steps, up to ~${n} conversations, about ${(steps*sec/60).toFixed(1)} minutes (stops early at the first failing step).`;return true}
function sync(){const open=$("channel").value==="open";$("openOnly").classList.toggle("hide",!open);$("url2w").classList.toggle("hide",!open);
$("targetLabel").textContent=open?"Open Messaging integration ID":"Web Messaging deployment ID";$("url1l").textContent=open?"API URL override":"WebSocket URL override";est();
$("scriptFs").classList.toggle("hide",open);$("go").disabled=!$("ack").checked||BAD}
["channel","start","step","max","secs","ack"].forEach(i=>$(i).addEventListener("input",sync));sync();
fetch("/info",{headers:{"X-Token":TOKEN}}).then(r=>r.json()).then(i=>{if(!i.websockets){const b=$("banner");b.style.display="block";b.textContent="Web Messaging needs the 'websockets' package. Run: pip install websockets"}});
let FILES=[];
$("files").addEventListener("change",async()=>{FILES=[];BAD=false;showErr("");const box=$("parsed");box.innerHTML="";let bad=false;
for(const f of $("files").files){const content=await f.text();const r=await api("/parse",{method:"POST",headers:{"X-Token":TOKEN,"Content-Type":"application/json"},body:JSON.stringify({name:f.name,content})});const j=await r.json();
const d=document.createElement("details");d.open=true;const s=document.createElement("summary");
if(r.ok){FILES.push({name:f.name,content});s.textContent=f.name+": "+j.customer_turns.length+" customer turn(s) of "+j.total_turns+" ("+j.format+")";d.append(s);const ol=document.createElement("ol");j.customer_turns.forEach(t=>{const li=document.createElement("li");li.textContent=t.text.length>140?t.text.slice(0,140)+"…":t.text;ol.append(li)});d.append(ol)}
else{bad=true;s.textContent=f.name+": "+(j.error||"could not read");s.className="err";d.append(s)}
box.append(d)}
BAD=bad;if(bad)showErr("One or more transcripts could not be read (see the red message above). Remove or fix them to continue.");sync()});
$("f").addEventListener("submit",async e=>{e.preventDefault();showErr("");if(!est())return;
const body={channel:$("channel").value,target:$("target").value.trim(),domain:$("domain").value.trim(),start:+$("start").value,step:+$("step").value,max:+$("max").value,secs:+$("secs").value,failpct:+$("failpct").value,rto:+$("rto").value,pattern:$("pat").value,messages:$("msgs").value,url1:$("url1").value.trim(),url2:$("url2").value.trim(),cid:$("cid").value.trim(),csec:$("csec").value,ack:$("ack").checked,files:$("channel").value==="web"?FILES:[],delay:+$("delay").value,recorded:$("rec").checked};
const r=await api("/start",{method:"POST",headers:{"X-Token":TOKEN,"Content-Type":"application/json"},body:JSON.stringify(body)});const j=await r.json();
if(!r.ok){showErr(j.error||"Could not start the test");return}
$("csec").value="";$("out").classList.remove("hide");$("outh").classList.remove("hide");$("stop").classList.remove("hide");$("go").disabled=true;$("done").textContent="";poll()});
$("stop").onclick=()=>fetch("/stop",{method:"POST",headers:{"X-Token":TOKEN}});
async function poll(){const r=await api("/status",{headers:{"X-Token":TOKEN}});const j=await r.json();const o=$("out");o.textContent=j.lines.join("\n");o.scrollTop=o.scrollHeight;
if(j.running){timer=setTimeout(poll,1000)}else{$("stop").classList.add("hide");sync();
$("done").innerHTML=j.report?'<p>Finished. <a href="'+j.report+'" target="_blank">Open the report</a></p>':'<p class="err">The test ended without a report'+(j.code?(' (exit '+j.code+')'):'')+'. See the output above.</p>'}}
</script></main></body></html>"""


class State:
    lock = threading.Lock()
    proc = None
    lines = []
    outdir = None
    code = None
    msgfile = None
    tmpdir = None


S = State()


def pump(proc):
    for line in iter(proc.stdout.readline, ""):
        line = line.rstrip("\n")
        with S.lock:
            S.lines.append(line)
            m = re.match(r"^Results: (.+)$", line)
            if m:
                S.outdir = m.group(1).strip()
    proc.wait()
    with S.lock:
        S.code = proc.returncode
    if S.msgfile and os.path.exists(S.msgfile):
        os.unlink(S.msgfile)
    if S.tmpdir:
        shutil.rmtree(S.tmpdir, ignore_errors=True)
        S.tmpdir = None


def num(v, lo, hi, name):
    try:
        v = float(v)
    except (TypeError, ValueError):
        raise ValueError(f"{name} must be a number")
    if not (lo <= v <= hi):
        raise ValueError(f"{name} must be between {lo:g} and {hi:g}")
    return v


def build_cmd(b):
    if b.get("channel") not in ("web", "open"):
        raise ValueError("Unknown channel")
    if not b.get("ack"):
        raise ValueError("Please tick the acknowledgement box")
    target = str(b.get("target", ""))
    if not ID_RE.match(target):
        raise ValueError("The ID looks invalid (letters, digits, - . _ only)")
    domain = str(b.get("domain", "")).lower()
    if not DOMAIN_RE.match(domain):
        raise ValueError("The region domain looks invalid")
    start, step, mx = num(b["start"], 1, 5000, "Start"), num(b["step"], 1, 5000, "Step"), num(b["max"], 1, 5000, "Stop")
    if mx < start:
        raise ValueError("Stop must be at least Start")
    secs = num(b["secs"], 5, 3600, "Seconds per step")
    failpct = num(b["failpct"], 0.1, 100, "Failure %")
    rto = num(b["rto"], 1, 600, "Reply wait")
    env = dict(os.environ, PYTHONUNBUFFERED="1")
    for k in ("GC_CLIENT_ID", "GC_CLIENT_SECRET"):
        env.pop(k, None)
    web = b["channel"] == "web"
    cmd = [sys.executable, "-u", os.path.join(HERE, "webmsg_loadtest.py" if web else "openmsg_loadtest.py"),
           "--deployment-id" if web else "--integration-id", target, "--domain", domain,
           "--start-rpm", f"{start:g}", "--step-rpm", f"{step:g}", "--max-rpm", f"{mx:g}",
           "--step-seconds", f"{secs:g}", "--fail-pct", f"{failpct:g}", "--reply-timeout", f"{rto:g}",
           "--out-dir", RESULTS, "--yes"]
    if str(b.get("pattern", "")).strip():
        re.compile(b["pattern"])
        cmd += ["--error-pattern", b["pattern"]]
    if str(b.get("messages", "")).strip():
        fd, path = tempfile.mkstemp(suffix=".txt")
        with os.fdopen(fd, "w") as fh:
            fh.write(b["messages"])
        S.msgfile = path
        cmd += ["--messages-file", path]
    files = b.get("files") or []
    if files:
        if not web:
            raise ValueError("Transcript replay is only available for Web Messaging")
        if len(files) > 10:
            raise ValueError("Please upload at most 10 transcripts")
        S.tmpdir = tempfile.mkdtemp(prefix="loadtest-tx-")
        for i, f in enumerate(files):
            name = str(f.get("name", "")).lower()
            ext = ".csv" if name.endswith(".csv") else ".json" if name.endswith(".json") else ".txt"
            try:
                parse_transcript(name, str(f.get("content", "")))
            except TranscriptError as e:
                raise ValueError(f"{f.get('name')}: {e}")
            safe = re.sub(r"[^A-Za-z0-9._-]", "_", os.path.basename(str(f.get("name", ""))))[:60] or f"transcript{ext}"
            os.makedirs(os.path.join(S.tmpdir, str(i)))
            path = os.path.join(S.tmpdir, str(i), safe)
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(str(f["content"]))
            cmd += ["--transcript", path]
        cmd += ["--turn-delay", f"{num(b.get('delay', 1), 0, 120, 'Pause between turns'):g}"]
        if b.get("recorded"):
            cmd += ["--recorded-timing"]
    u1, u2 = str(b.get("url1", "")).strip(), str(b.get("url2", "")).strip()
    if u1:
        cmd += ["--ws-url" if web else "--api-url", u1]
    if u2 and not web:
        cmd += ["--login-url", u2]
    if not web:
        if not (b.get("cid") and b.get("csec")):
            raise ValueError("Open Messaging needs an OAuth client ID and secret")
        env["GC_CLIENT_ID"], env["GC_CLIENT_SECRET"] = str(b["cid"]), str(b["csec"])
    return cmd, env


class H(BaseHTTPRequestHandler):
    server_version = "loadtest-ui"

    def log_message(self, *a):
        pass

    def _ok_host(self):
        host = (self.headers.get("Host") or "").split(":")[0]
        return host in ("127.0.0.1", "localhost")

    def _json(self, obj, code=200):
        b = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(b)

    def _authed(self):
        return self._ok_host() and secrets.compare_digest(self.headers.get("X-Token", ""), TOKEN)

    def do_GET(self):
        if not self._ok_host():
            return self._json({"error": "bad host"}, 403)
        path = urlparse(self.path).path
        if path == "/":
            b = PAGE.replace("__TOKEN__", TOKEN).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            return self.wfile.write(b)
        if path == "/info":
            if not self._authed():
                return self._json({"error": "forbidden"}, 403)
            try:
                import websockets  # noqa: F401
                ok = True
            except ImportError:
                ok = False
            return self._json({"websockets": ok})
        if path == "/status":
            if not self._authed():
                return self._json({"error": "forbidden"}, 403)
            with S.lock:
                running = S.proc is not None and S.code is None
                report = None
                if not running and S.outdir:
                    rp = os.path.join(S.outdir, "report.html")
                    if os.path.exists(rp):
                        report = "/report/" + os.path.basename(S.outdir) + "/report.html"
                return self._json({"running": running, "lines": S.lines[-400:], "report": report, "code": S.code})
        if path.startswith("/report/"):
            rel = unquote(path[len("/report/"):])
            full = os.path.realpath(os.path.join(RESULTS, rel))
            if not full.startswith(os.path.realpath(RESULTS) + os.sep) or not full.endswith("report.html") \
                    or not os.path.isfile(full):
                return self._json({"error": "not found"}, 404)
            b = open(full, "rb").read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            return self.wfile.write(b)
        self._json({"error": "not found"}, 404)

    def do_POST(self):
        if not self._authed():
            return self._json({"error": "forbidden"}, 403)
        path = urlparse(self.path).path
        if path == "/start":
            try:
                b = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
                with S.lock:
                    if S.proc is not None and S.code is None:
                        return self._json({"error": "A test is already running"}, 409)
                cmd, env = build_cmd(b)
            except (ValueError, KeyError, re.error, json.JSONDecodeError) as e:
                return self._json({"error": str(e)}, 400)
            with S.lock:
                S.lines, S.outdir, S.code = ["Starting..."], None, None
                S.proc = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                          text=True, bufsize=1)
            threading.Thread(target=pump, args=(S.proc,), daemon=True).start()
            return self._json({"ok": True})
        if path == "/parse":
            try:
                b = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
                r = parse_transcript(str(b.get("name", "")), str(b.get("content", "")))
            except (TranscriptError, json.JSONDecodeError) as e:
                return self._json({"error": str(e)}, 400)
            return self._json(r)
        if path == "/stop":
            with S.lock:
                p = S.proc
            if p and S.code is None:
                p.send_signal(signal.SIGINT)
                threading.Timer(20, lambda: p.poll() is None and p.kill()).start()
            return self._json({"ok": True})
        self._json({"error": "not found"}, 404)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--no-browser", action="store_true")
    a = ap.parse_args()
    srv = ThreadingHTTPServer(("127.0.0.1", a.port), H)
    url = f"http://127.0.0.1:{a.port}/"
    print(f"Load test config page: {url}   (Ctrl+C to quit)")
    if not a.no_browser:
        threading.Timer(0.5, lambda: webbrowser.open(url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        if S.proc and S.code is None:
            S.proc.send_signal(signal.SIGINT)


if __name__ == "__main__":
    main()
