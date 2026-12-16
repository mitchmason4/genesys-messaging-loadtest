# Genesys Cloud messaging load test

Ramps conversations into a Genesys Cloud messaging channel at a steadily increasing rate (requests per
minute) and reports **the RPM at which it first fails and the error code**. Useful for finding rate limits
on anything behind an inbound message flow: the messaging layer, a bot flow, an AI agent (AVA), data actions.

The tool is deliberately agnostic to what the flow does. It never looks at the bot's answer unless you ask
it to. It counts a conversation as good if the channel accepted it and the bot replied, and as bad if there
was an error, a rejected/closed connection, or no reply in time.

Two scripts, one per channel type (`app.py` is a browser front end for both):

| Channel | Script | How it talks to Genesys | Needs |
|---|---|---|---|
| **Web Messaging** (deployment id) | `webmsg_loadtest.py` | Guest WebSocket (the same protocol the web messenger uses). Replies arrive on the same socket, so bot-side failures are seen directly. | `pip install -r requirements.txt` (no credentials for deployments that don't require auth) |
| **Open Messaging** (integration id) | `openmsg_loadtest.py` | REST `POST .../inbound/open/message` | Python only, plus an OAuth client (see below) |

Python 3.9+.

## Easiest way: the config page

```bash
pip install -r requirements.txt     # only needed for Web Messaging
python3 app.py
```

This opens a form in your browser (served from your own machine, `127.0.0.1` only). Enter the deployment
ID, region and ramp settings, tick the acknowledgement box, and press **Start**. Progress streams on the
page, and when the run finishes it links to a plain-English **HTML report**: the verdict, the rate where it
first failed, charts, a step-by-step table, and an explanation of each error code. For Open Messaging, the
page also asks for the OAuth client ID and secret; they are held in memory and passed to the test as
environment variables, never written to disk.

Every run (page or command line) also saves `report.html` next to its CSV/JSON in `ava-loadtest-results/`.

## Replaying a transcript (multi-turn)

Some limits depend on what the flow does on later turns (a data action, an AI call, a handoff). Upload a
transcript on the config page, or pass `--transcript FILE` on the command line, and each test conversation
replays the **customer's** turns from it: send one message, wait for the bot's reply, pause, send the next.
The bot's lines in the file are ignored, since the live bot answers. Several files are used in rotation.

Accepted formats: Genesys transcript JSON (`{"turns": [{"role": "user", "text": "..."}]}`), other JSON lists of
turns, CSV with speaker and text columns, or text lines such as `Customer: ...` / `Bot: ...`. A file with no
speaker labels is treated as one customer message per line. The page shows the customer turns it found so you
can check them before running.

Sample files to copy from: [examples/sample-transcript.txt](examples/sample-transcript.txt) and
[examples/sample-transcript.json](examples/sample-transcript.json).

The ramp is still in **conversations per minute**, but the report also shows messages sent and
approximate messages per minute, and a table of **which turn** failures landed on, which points at the part of
the flow that is limited. Pauses between turns default to 1 second (`--turn-delay`); `--recorded-timing` uses
the gaps in the transcript's timestamps instead. Transcript replay is available for Web Messaging only.

## Quick start: Web Messaging (command line)

```bash
pip install -r requirements.txt

python3 webmsg_loadtest.py \
  --deployment-id <web-messaging-deployment-id> \
  --domain mypurecloud.com \
  --start-rpm 20 --step-rpm 20 --max-rpm 200 --step-seconds 30
```

Find the deployment id in Admin > Message > Messenger Deployments. `--domain` is your region's domain
(`mypurecloud.com`, `usw2.pure.cloud`, `mypurecloud.ie`, ...).

Try one session first and print every frame the server sends:

```bash
python3 webmsg_loadtest.py --deployment-id <id> --probe
```

Each "request" is a full guest session: connect, `configureSession`, send one customer message, wait for
the bot's reply, `closeSession`. Each one is a brand-new conversation.

## Quick start: Open Messaging

```bash
export GC_CLIENT_ID=...  GC_CLIENT_SECRET=...   # OAuth client credentials
python3 openmsg_loadtest.py \
  --integration-id <open-messaging-integration-id> \
  --domain mypurecloud.com \
  --start-rpm 10 --step-rpm 10 --max-rpm 200 --step-seconds 60
```

The OAuth client needs the Client Credentials grant and a role with `conversation:message:create`.

The inbound POST only returns `202 Accepted`; a limit further down the flow does **not** fail that call.
To see bot-side failures, add `--webhook-port 8080`, expose that port (ngrok, cloudflared, ...) and set the
URL as the integration's outbound notification webhook. Use a dedicated test integration, because this
replaces its current webhook. Without it you only see messaging-API errors such as `429 too.many.requests`.

## What "fails" means

The ramp goes `start-rpm`, `start-rpm + step-rpm`, ... up to `max-rpm`, holding each step for
`--step-seconds`. A step **fails** when `--fail-pct` (default 1%) or more of its conversations are bad:

| Label | Meaning |
|---|---|
| `SESSION 429`, `SEND 4xx/5xx` | Genesys returned an error frame, with its code (web) |
| `HTTP 429 too.many.requests` etc. | Error response to the inbound POST (open) |
| `WS_CONNECT ...`, `WS_CLOSED <code>` | Socket could not be opened, or was closed by the server (web) |
| `NO_REPLY` | Accepted, but no bot reply within `--reply-timeout` seconds |
| `BOT_ERROR_REPLY` | Only if you pass `--error-pattern <regex>` and a reply matches it |

The ramp stops at the first failing step (`--keep-going` to continue) and prints the first failing RPM, the
last clean step below it, and the error codes with a sample response. Per-step CSV, per-conversation JSONL
and a JSON summary are written to `ava-loadtest-results/`.

Useful options (both scripts): `--fail-pct`, `--reply-timeout`, `--error-pattern`, `--messages-file`
(one customer utterance per line), `--abort-after`, `--yes` (skip the confirmation prompt).

## Test the tool without an org

```bash
python3 mocks/mock_webmsg.py --session-limit 100 &      # fake web messaging, 429s after 100 sessions/min
python3 webmsg_loadtest.py --deployment-id x --ws-url ws://127.0.0.1:8097/v1 \
  --start-rpm 60 --step-rpm 60 --max-rpm 300 --step-seconds 10 --yes
```

`mocks/mock_openmsg.py` does the same for the REST channel (`--api-limit`, `--ava-limit`, `--webhook`).

## Things to know

- **This creates real conversations** in your org and uses real bot/AVA capacity. Start low. The tool asks
  for confirmation before sending anything.
- Conversations end when the flow ends them (web sessions are closed by the client); watch for leftovers
  in the queue or in routing if your flow transfers to agents.
- Other users and integrations in the org may see rate limits (429) while a test runs.
- Without a transcript every conversation sends one message; with one it replays all the customer turns (see above). The bot's replies are not judged unless you pass `--error-pattern` (for example `"error occurred"`), so a bot-side error message can be counted as a normal reply and the failure only shows up on the next turn.
- Failed conversations keep their raw frames (first 100), and the report shows a timeline and the server's responses for each kind of failure.
- The client machine can be the bottleneck at high rates; the Open Messaging script warns when its send
  lag grows. Run from a well-connected host for very high RPM.
- The Open Messaging request body was built from public docs and has not been validated against every org
  configuration; check a low-RPM first run.
- Only test systems you own or are authorized to load test. This is a diagnostics tool, not a stress tool
  for third-party services.

## License

MIT, see [LICENSE](LICENSE).
