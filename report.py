"""Writes a self-contained, plain-English HTML report for a load test run. Stdlib only."""
import datetime as dt
import html
import json
import re

E = html.escape

# (regex on error label, title, explanation, kind)   kind: capacity | config | network | other
GLOSSARY = [
    (r"\b429\b", "429 Too Many Requests",
     "A rate limit was exceeded and the request was rejected. This is the classic \"you hit the limit\" signal.",
     "capacity"),
    (r"NO_REPLY", "No reply",
     "The conversation was accepted but nothing answered within the reply timeout. Usually a downstream part "
     "(bot flow, AI agent, data action) is saturated or throttled, or the flow does not respond to this input.",
     "capacity"),
    (r"SESSION_TIMEOUT", "Session timeout",
     "The messaging service did not confirm the session in time. Often a sign the service is overloaded.",
     "capacity"),
    (r"WS_CLOSED", "Connection closed by server",
     "The server closed the WebSocket mid-conversation. The number is the WebSocket close code.",
     "capacity"),
    (r"WS_CONNECT HTTP (401|403)", "Connection refused (auth / origin)",
     "The deployment refused the connection. Check that it is active, allows your origin, and does not require "
     "authentication.", "config"),
    (r"WS_CONNECT HTTP 4\d\d", "Connection refused",
     "The server rejected the WebSocket upgrade. Usually a wrong deployment ID or region.", "config"),
    (r"WS_CONNECT HTTP 5\d\d", "Server error on connect", "The service failed while accepting the connection.",
     "capacity"),
    (r"WS_CONNECT|NETWORK", "Network / connection error",
     "The connection could not be made or dropped at the network level (timeout, DNS, TLS). This can also be "
     "caused by the machine running the test, not Genesys.", "network"),
    (r"HTTP 400|bad\.request", "400 Bad request",
     "The request was rejected as invalid. This is normally a configuration problem (wrong ID, wrong channel "
     "type), not a capacity limit.", "config"),
    (r"HTTP (401|403)", "Not authorized",
     "The credentials were rejected or lack permission. A configuration problem, not a capacity limit.", "config"),
    (r"HTTP 404", "Not found", "The ID or URL does not exist in this region/org. A configuration problem.",
     "config"),
    (r"HTTP 5\d\d", "Server error", "The service failed while handling the request.", "capacity"),
    (r"SEND \d+", "Error sending message", "The service returned an error frame when the message was sent. "
     "The number is the error code.", "other"),
    (r"SESSION \d+", "Error starting session", "The service returned an error frame when the session was "
     "configured. The number is the error code.", "other"),
    (r"BOT_ERROR_REPLY", "Bot error reply", "The bot replied, but the reply matched the error pattern you "
     "supplied.", "other"),
]


def explain(label):
    for rx, title, text, kind in GLOSSARY:
        if re.search(rx, label):
            return title, text, kind
    return label, "An error this report does not recognise. See sessions.jsonl in the results folder.", "other"


def _fmt_s(x):
    if x is None:
        return "-"
    return f"{x * 1000:.0f} ms" if x < 10 else f"{x:.1f} s"


def _norm_steps(channel, steps):
    out = []
    for s in steps:
        if channel == "web":
            p50, p95, ok = s.get("reply_p50"), s.get("reply_p95"), s.get("ok")
        else:
            has_reply = s.get("replied") is not None
            p50 = s.get("reply_p50") if has_reply else s.get("p50")
            p95 = s.get("reply_p95") if has_reply else s.get("p95")
            ok = s.get("http_ok")
        out.append({"rpm": s["rpm"], "sent": s["sent"], "ok": ok, "bad": s["bad"], "fail_pct": s["fail_pct"],
                    "failed": s["failed"], "errors": s.get("errors", {}), "p50": p50, "p95": p95,
                    "sample_error": s.get("sample_error"), "sample_reply": s.get("sample_reply"),
                    "msgs": s.get("msgs"), "avg_turns": s.get("avg_turns") or 1, "by_turn": s.get("by_turn") or {},
                    "ended_early": s.get("ended_early", 0), "dur_p50": s.get("dur_p50")})
    return sorted(out, key=lambda x: x["rpm"])


def _bars(steps):
    W, H, L, B = 720, 230, 46, 34
    n = len(steps)
    top = max(5.0, max(s["fail_pct"] for s in steps))
    bw = (W - L - 10) / max(n, 1)
    g = [f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="Failure rate per step">']
    for frac in (0, .5, 1):
        y = H - B - frac * (H - B - 14)
        g.append(f'<line x1="{L}" x2="{W - 6}" y1="{y:.0f}" y2="{y:.0f}" class="grid"/>'
                 f'<text x="{L - 6}" y="{y + 4:.0f}" class="ax" text-anchor="end">{top * frac:.0f}%</text>')
    for i, s in enumerate(steps):
        h = (H - B - 14) * s["fail_pct"] / top
        x = L + i * bw + bw * .15
        cls = "bad" if s["failed"] else "good"
        h = max(h, 2)
        g.append(f'<rect x="{x:.1f}" y="{H - B - h:.1f}" width="{bw * .7:.1f}" height="{h:.1f}" class="{cls}">'
                 f'<title>{s["rpm"]:g} rpm: {s["fail_pct"]}% failed ({s["bad"]} of {s["sent"]})</title></rect>')
        if n <= 14 or i % 2 == 0:
            g.append(f'<text x="{x + bw * .35:.1f}" y="{H - B + 16}" class="ax" text-anchor="middle">{s["rpm"]:g}</text>')
    g.append(f'<text x="{(L + W) / 2:.0f}" y="{H - 4}" class="ax" text-anchor="middle">requests per minute</text></svg>')
    return "".join(g)


def _lines(steps, label):
    pts = [s for s in steps if s["p95"] is not None]
    if len(pts) < 2:
        return ""
    W, H, L, B = 720, 230, 52, 34
    top = max(s["p95"] for s in pts) * 1.15 or 1
    xs = lambda r: L + (r - pts[0]["rpm"]) / max(pts[-1]["rpm"] - pts[0]["rpm"], 1) * (W - L - 16)
    ys = lambda v: H - B - v / top * (H - B - 14)
    g = [f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="{E(label)}">']
    for frac in (0, .5, 1):
        y = H - B - frac * (H - B - 14)
        g.append(f'<line x1="{L}" x2="{W - 6}" y1="{y:.0f}" y2="{y:.0f}" class="grid"/>'
                 f'<text x="{L - 6}" y="{y + 4:.0f}" class="ax" text-anchor="end">{_fmt_s(top * frac)}</text>')
    for key, cls in (("p95", "l95"), ("p50", "l50")):
        d = " ".join(f'{xs(s["rpm"]):.1f},{ys(s[key]):.1f}' for s in pts if s[key] is not None)
        g.append(f'<polyline points="{d}" class="{cls}" fill="none"/>')
        for s in pts:
            if s[key] is not None:
                g.append(f'<circle cx="{xs(s["rpm"]):.1f}" cy="{ys(s[key]):.1f}" r="3" class="{cls}d">'
                         f'<title>{s["rpm"]:g} rpm {key}: {_fmt_s(s[key])}</title></circle>')
    for s in pts:
        g.append(f'<text x="{xs(s["rpm"]):.1f}" y="{H - B + 16}" class="ax" text-anchor="middle">{s["rpm"]:g}</text>')
    g.append(f'<text x="{(L + W) / 2:.0f}" y="{H - 4}" class="ax" text-anchor="middle">requests per minute</text></svg>')
    return "".join(g)


def _frame_row(e, t0):
    """One timeline row (time, who, what) for a captured frame."""
    t = f"{e['t'] - t0:.1f}s"
    if e.get("dir") == "out":
        return t, "Customer", f"turn {e.get('turn')}: {e.get('text')}"
    f = e.get("frame") or {}
    b = f.get("body")
    if f.get("type") == "response" and isinstance(f.get("code"), int) and f["code"] >= 400:
        return t, "Server ERROR", f"code {f['code']}: {json.dumps(b)[:300]}"
    if isinstance(b, dict) and f.get("type") == "message":
        d = str(b.get("direction", "")).lower()
        if b.get("type") == "Event":
            parts = []
            for ev in b.get("events") or []:
                et = ev.get("eventType", "event")
                sub = (ev.get(str(et).lower()) or {}).get("type") if isinstance(ev.get(str(et).lower()), dict) else None
                parts.append(f"{et} {sub}" if sub else str(et))
            evs = ", ".join(parts) or "event"
            return t, "Event", evs
        who = "Bot" if d == "outbound" else "Echo of customer"
        return t, who, b.get("text") or json.dumps(b.get("content") or b)[:200]
    return t, f.get("class") or f.get("type") or "frame", json.dumps(b)[:160] if b is not None else ""


def _failure_html(recs):
    """Group failed conversations by what happened, with an example timeline and raw frames for each group."""
    bad = [r for st in sorted(recs) for r in recs[st] if not r.get("ok")]
    if not bad:
        return ""
    groups = {}
    for r in bad:
        last_bot = "(the bot had not said anything)" if r.get("frames") else "(frames not captured; only the first 100 failures are kept)"
        for e in r.get("frames") or []:
            b = (e.get("frame") or {}).get("body")
            if e.get("dir") == "in" and isinstance(b, dict) and str(b.get("direction")).lower() == "outbound" \
                    and b.get("type") != "Event" and (e["frame"].get("type") == "message"):
                last_bot = b.get("text") or "(non-text reply)"
        groups.setdefault((r.get("label"), r.get("fail_turn"), last_bot), []).append(r)
    out = ["<h2>What the failed conversations looked like</h2>",
           f"<p>{len(bad)} conversations failed. They are grouped by error, the customer turn they failed on, and the "
           "last thing the bot said before that. Open a group for a timeline and the raw frames the server sent.</p>",
           "<table><tr><th>Count</th><th>Error</th><th>Failed on turn</th><th>Last thing the bot said</th></tr>"]
    ordered = sorted(groups.items(), key=lambda kv: -len(kv[1]))
    for (label, turn, last), rs in ordered:
        out.append(f"<tr><td>{len(rs)}</td><td style='white-space:nowrap'><code>{E(str(label))}</code></td><td>{turn if turn else '-'}</td><td>{E(last)}</td></tr>")
    out.append("</table>")
    for i, ((label, turn, last), rs) in enumerate(ordered, 1):
        ex = next((r for r in rs if r.get("frames")), None)
        out.append(f"<details{' open' if i == 1 else ''}><summary><b>Group {i}:</b> {len(rs)} x <code>{E(str(label))}</code>"
                   f" on turn {turn if turn else '-'}, after the bot said &ldquo;{E(last[:80])}&rdquo;</summary>")
        if not ex:
            out.append(f"<p class='muted'>No raw frames were kept for this group (only the first 100 failures are kept). Detail: {E(str(rs[0].get('detail')))}</p></details>")
            continue
        fr = ex["frames"]
        t0 = fr[0]["t"]
        out.append(f"<p class='muted'>Example: conversation #{ex['n']}. Detail: {E(str(ex.get('detail')))}</p>"
                   "<table><tr><th>Time</th><th>From</th><th>Content</th></tr>")
        for e in fr:
            tm, who, what = _frame_row(e, t0)
            cls = " class='fail'" if who == "Server ERROR" else ""
            out.append(f"<tr{cls}><td>{tm}</td><td>{E(who)}</td><td>{E(str(what))}</td></tr>")
        last_t = fr[-1]["t"] - t0
        if ex.get("label") == "NO_REPLY":
            out.append(f"<tr class='fail'><td>{last_t:.1f}s+</td><td>(nothing)</td><td>No further frames from the server until the reply timeout.</td></tr>")
        out.append("</table>")
        raw = json.dumps([e if e.get("dir") == "out" else {"t_rel": round(e["t"] - t0, 2), **e["frame"]} for e in fr], indent=2)
        out.append(f"<details><summary>Raw frames for this example (JSON)</summary><pre>{E(raw)}</pre></details></details>")
    return "".join(out)


def write_report(path, channel, args, steps, started, finished=None, recs=None):
    finished = finished or dt.datetime.now().timestamp()
    st = _norm_steps(channel, steps)
    chan_name = "Web Messaging" if channel == "web" else "Open Messaging"
    target = args.get("deployment_id") if channel == "web" else args.get("integration_id")
    failed = [s for s in st if s["failed"]]
    clean = [s for s in st if not s["failed"]]
    total_sent = sum(s["sent"] for s in st)
    total_bad = sum(s["bad"] for s in st)
    total_msgs = sum(s["msgs"] or s["sent"] for s in st)
    info = args.get("script_info") or []
    multi = any(s["avg_turns"] > 1 for s in st)
    early = sum(s["ended_early"] for s in st)
    first = min(failed, key=lambda s: s["rpm"]) if failed else None
    last_ok = max((s["rpm"] for s in clean if first and s["rpm"] < first["rpm"]), default=None)
    top_clean = max((s["rpm"] for s in clean), default=None)

    # ---- verdict + explanation
    if not st:
        verdict_cls, headline = "warn", "No steps completed"
        body = "<p>The test stopped before any step finished. Check the console output for the reason.</p>"
    elif first:
        verdict_cls = "bad"
        headline = f"First failure at {first['rpm']:g} requests per minute"
        lines = [f"<p>At <b>{first['rpm']:g} rpm</b>, {first['fail_pct']}% of conversations failed "
                 f"({first['bad']} of {first['sent']}), which is at or over the {args.get('fail_pct', 1)}% "
                 f"failure threshold.</p>"]
        if last_ok is not None:
            lines.append(f"<p>The highest step that ran clean was <b>{last_ok:g} rpm</b>, so the limit lies "
                         f"<b>between {last_ok:g} and {first['rpm']:g} rpm</b>. To pin it down, re-run with "
                         f"<code>start-rpm {last_ok:g}</code> and a smaller step size.</p>")
        else:
            lines.append("<p>There was no clean step below it, so the problem is at or below your starting rate. "
                         "If the errors look like configuration problems (see below), fix those first.</p>")
        if multi and last_ok is not None:
            at = first["avg_turns"]
            lines.append(f"<p>Each conversation sends about {at:g} customer messages, so that is roughly "
                         f"<b>{last_ok * at:g} to {first['rpm'] * at:g} messages per minute</b>. If the limit you are "
                         f"testing is counted in messages or AI calls rather than conversations, compare against "
                         f"those numbers.</p>")
        kinds = {explain(k)[2] for k in first["errors"]}
        if kinds == {"config"}:
            lines.append("<p class='note'><b>Heads up:</b> every error at this step looks like a configuration "
                         "problem (wrong ID, region or permissions) rather than a capacity limit. Fix the "
                         "configuration and run again before drawing conclusions about limits.</p>")
        elif "network" in kinds and len(kinds) == 1:
            lines.append("<p class='note'><b>Heads up:</b> these are network-level errors. They can come from the "
                         "machine or network running the test as well as from Genesys. Try a better-connected "
                         "host before treating this as a platform limit.</p>")
        body = "".join(lines)
    else:
        verdict_cls = "good"
        headline = f"No failures up to {top_clean:g} requests per minute"
        body = (f"<p>Every step ran clean (under {args.get('fail_pct', 1)}% failures), up to the highest rate "
                f"tested, <b>{top_clean:g} rpm</b>. <b>The limit was not reached.</b> Raise "
                f"<code>max-rpm</code> to keep looking.</p>")
    if st and min(s["sent"] for s in st) < 20:
        body += (f"<p class='note'>Small steps send few conversations (as few as {min(s['sent'] for s in st)}), "
                 f"so a low failure rate can slip under the threshold. Use longer steps for a firmer answer.</p>")

    # ---- error glossary for labels seen anywhere
    seen = {}
    for s in st:
        for k, v in s["errors"].items():
            seen[k] = seen.get(k, 0) + v
    gl = ""
    if seen:
        rows = "".join(
            f"<tr><td><code>{E(k)}</code></td><td>{v}</td><td><b>{E(explain(k)[0])}</b><br>{E(explain(k)[1])}</td></tr>"
            for k, v in sorted(seen.items(), key=lambda kv: -kv[1]))
        gl = (f"<h2>Errors seen, in plain English</h2><table><tr><th>Error</th><th>Count</th><th>What it means</th></tr>"
              f"{rows}</table>")
    sample = ""
    if first and first.get("sample_error"):
        se = first["sample_error"]
        sample = f"<p class='muted'>Example from the first failing step: <code>{E(' '.join(map(str, se)))[:300]}</code></p>"
    reply = next((s["sample_reply"] for s in st if s.get("sample_reply")), None)
    reply_note = (f"<p class='muted'>Example bot reply seen: <code>{E(reply[:200])}</code> (reply content is not "
                  f"judged unless you set an error pattern).</p>") if reply else ""

    # ---- table
    trs = "".join(
        f"<tr class='{'fail' if s['failed'] else ''}'><td>{s['rpm']:g}</td><td>{s['sent']}</td><td>{s['ok']}</td>"
        f"<td>{s['bad']}</td><td>{s['fail_pct']}%</td>"
        + (f"<td>{s['msgs']}</td><td>~{s['rpm'] * s['avg_turns']:g}</td>" if multi else "") +
        f"<td>{_fmt_s(s['p50'])}</td><td>{_fmt_s(s['p95'])}</td>"
        f"<td>{'<b>FAIL</b>' if s['failed'] else 'ok'}</td></tr>" for s in st)
    lat_label = "Bot reply time" if channel == "web" or any(s.get('replied') is not None for s in steps) else "API response time"
    shown = [("Channel", chan_name), ("Deployment ID" if channel == "web" else "Integration ID", target),
             ("Region", args.get("domain")), ("Start / step / max rpm",
              f"{args.get('start_rpm'):g} / {args.get('step_rpm'):g} / {args.get('max_rpm'):g}"),
             ("Seconds per step", f"{args.get('step_seconds'):g}"),
             ("Failure threshold", f"{args.get('fail_pct')}% of a step"),
             ("Reply timeout", f"{args.get('reply_timeout'):g} s"),
             ("Error pattern", args.get("error_pattern") or "none (replies are not judged)")]
    cfg = "".join(f"<tr><th>{E(str(k))}</th><td>{E(str(v))}</td></tr>" for k, v in shown)
    t0 = dt.datetime.fromtimestamp(started).strftime("%Y-%m-%d %H:%M:%S")
    mins = (finished - started) / 60

    script_html = ""
    if info:
        li = "".join(f"<li><code>{E(x['name'])}</code>: {x['turns']} customer turn(s)</li>" for x in info)
        script_html = ("<h2>What each conversation does</h2><p>Each conversation replays the <b>customer turns</b> of "
                       "the uploaded transcript, in order: it sends one customer message, waits for the bot's reply, "
                       "pauses, then sends the next. The bot's own lines in the transcript are ignored (the live bot "
                       "answers instead). With several transcripts, conversations take them in turn.</p>"
                       f"<ul>{li}</ul>")
        if early:
            script_html += (f"<p class='muted'>{early} conversation(s) were ended by the bot or flow before every "
                            f"customer turn was sent. That is not counted as a failure.</p>")
    turn_html = ""
    agg = {}
    for s_ in st:
        for t_, (att, bad_) in s_["by_turn"].items():
            a_ = agg.setdefault(int(t_), [0, 0])
            a_[0] += att
            a_[1] += bad_
    if multi and any(v[1] for v in agg.values()):
        rows_t = "".join(f"<tr><td>{t_}</td><td>{v[0]}</td><td>{v[1]}</td><td>{(100 * v[1] / v[0]) if v[0] else 0:.1f}%</td></tr>"
                         for t_, v in sorted(agg.items()))
        turn_html = ("<h2>Where in the conversation failures happened</h2><p>Limits set by the flow (for example a "
                     "data action or AI call used on one particular turn) show up as failures concentrated on that "
                     f"turn number.</p><table><tr><th>Customer turn</th><th>Reached</th><th>Failed on it</th><th>Failure rate</th></tr>{rows_t}</table>")
    fail_html = _failure_html(recs) if recs else ""
    doc = f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Load test report</title>
<style>
:root{{--bg:#fff;--fg:#1d2230;--mut:#5d6578;--card:#f5f6f9;--line:#dfe2ea;--ok:#2f8f5b;--bad:#cc3b3b;--warn:#b8860b;--acc:#2b5fd9;--accbg:#e8effd}}
@media (prefers-color-scheme:dark){{:root{{--bg:#14171f;--fg:#e6e9f2;--mut:#9aa3b8;--card:#1d212c;--line:#2e3445;--ok:#4cc38a;--bad:#ff6b6b;--warn:#e0b44c;--acc:#7da2ff;--accbg:#1f2a47}}}}
*{{box-sizing:border-box}}body{{margin:0;background:var(--bg);color:var(--fg);font:16px/1.55 system-ui,-apple-system,Segoe UI,sans-serif}}
main{{max-width:880px;margin:0 auto;padding:28px 16px 60px}}h1{{font-size:24px;margin:0 0 4px}}h2{{font-size:18px;margin:34px 0 8px}}
.muted{{color:var(--mut);font-size:14px}}code{{background:var(--card);padding:1px 5px;border-radius:4px;font-size:13px;word-break:break-word}}
.verdict{{border-left:6px solid var(--line);background:var(--card);padding:14px 18px;border-radius:6px;margin:18px 0}}
.verdict.good{{border-color:var(--ok)}}.verdict.bad{{border-color:var(--bad)}}.verdict.warn{{border-color:var(--warn)}}
.verdict h2{{margin:0 0 6px;font-size:22px}}.note{{background:var(--accbg);padding:8px 12px;border-radius:6px}}
table{{border-collapse:collapse;width:100%;font-size:14px;display:block;overflow-x:auto}}th,td{{padding:6px 10px;border-bottom:1px solid var(--line);text-align:left;vertical-align:top}}
th{{color:var(--mut);font-weight:600}}tr.fail td{{background:color-mix(in srgb,var(--bad) 12%,transparent)}}
svg{{width:100%;height:auto;background:var(--card);border-radius:6px}}.grid{{stroke:var(--line)}}.ax{{fill:var(--mut);font-size:11px}}
.good{{fill:var(--ok)}}.bad{{fill:var(--bad)}}.l95{{stroke:var(--acc);stroke-width:2}}.l50{{stroke:var(--ok);stroke-width:2}}
.l95d{{fill:var(--acc)}}.l50d{{fill:var(--ok)}}.legend{{font-size:13px;color:var(--mut)}}
details{{margin:10px 0;border:1px solid var(--line);border-radius:6px;padding:8px 12px}}summary{{cursor:pointer}}pre{{background:var(--card);padding:10px;border-radius:6px;overflow:auto;max-height:420px;font-size:12px}}
</style></head><body><main>
<h1>Load test report</h1>
<div class="muted">{E(chan_name)} &middot; {E(str(target))} &middot; started {E(t0)} &middot; ran {mins:.1f} min &middot; {total_sent} conversations{(', ' + str(total_msgs) + ' messages') if multi else ''}, {total_bad} failed</div>
<div class="verdict {verdict_cls}"><h2>{E(headline)}</h2>{body}{sample}{reply_note}</div>
<h2>How the test works</h2>
<p>The tool starts at {args.get('start_rpm'):g} conversations per minute and raises the rate by {args.get('step_rpm'):g} every
{args.get('step_seconds'):g} seconds, up to {args.get('max_rpm'):g}. Each conversation is brand new and {'replays the customer turns of an uploaded transcript' if info else 'sends one customer message'}.
A conversation counts as <b>failed</b> if there is an error, the connection is refused or dropped, or the bot does not reply
within {args.get('reply_timeout'):g} seconds. A step <b>fails</b> when {args.get('fail_pct')}% or more of its conversations fail, and
the test stops at the first failing step. The tool does not look at what the bot says.</p>
<h2>Failure rate by step</h2>{_bars(st) if st else ''}
<p class="legend">Green bars are steps that passed; red bars failed. Hover a bar for details.</p>
{('<h2>' + lat_label + ' by step</h2>' + _lines(st, lat_label) + '<p class="legend"><span style="color:var(--ok)">&#9679;</span> median &nbsp; <span style="color:var(--acc)">&#9679;</span> 95th percentile (the slowest 1 in 20). Rising latency before the first failure is an early warning.</p>') if _lines(st, lat_label) else ''}
<h2>Step by step</h2>
<table><tr><th>Rate (rpm)</th><th>Conversations</th><th>OK</th><th>Failed</th><th>Failed %</th>{'<th>Messages sent</th><th>Approx. messages / min</th>' if multi else ''}<th>{lat_label} median</th><th>{lat_label} p95</th><th>Result</th></tr>{trs}</table>
{gl}
{script_html}{turn_html}{fail_html}<h2>Settings used</h2><table>{cfg}</table>
<h2>Caveats</h2>
<ul class="muted"><li>This created real conversations in the organisation and used real bot capacity.</li>
<li>Limits can be per minute, per second bursts or per concurrency, and may be shared with other traffic in the org. The result is the rate at which <i>this</i> test first failed, not a guaranteed capacity.</li>
<li>{"Only the customer turns of the uploaded transcript are replayed; the bot answers live, so its replies (and the path through the flow) may differ from the recording." if info else "Only the first turn of a conversation is exercised. Upload a transcript to replay multi-turn conversations."}</li>
<li>The machine running the test can itself be the bottleneck at high rates.</li></ul>
</main></body></html>"""
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(doc)
    return path
