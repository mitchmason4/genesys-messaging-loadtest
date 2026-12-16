#!/usr/bin/env python3
"""Mock Genesys Web Messaging guest WebSocket, for testing webmsg_loadtest.py offline.
  --session-limit N  configureSession calls per rolling 60s before an error frame code 429
  --ava-limit N      bot replies per rolling 60s; beyond it the bot says 'something went wrong'
  --silent           beyond --ava-limit, send no reply at all
"""
import argparse, asyncio, collections, json, time
import websockets

p = argparse.ArgumentParser()
p.add_argument("--port", type=int, default=8097)
p.add_argument("--session-limit", type=int, default=0)
p.add_argument("--ava-limit", type=int, default=0)
p.add_argument("--silent", action="store_true")
a = p.parse_args()
sess, ava = collections.deque(), collections.deque()


def roll(dq, limit):
    now = time.time()
    while dq and dq[0] < now - 60:
        dq.popleft()
    if limit and len(dq) >= limit:
        return False
    dq.append(now)
    return True


async def handler(ws):
    try:
        async for raw in ws:
            m = json.loads(raw)
            if m["action"] == "configureSession":
                if not roll(sess, a.session_limit):
                    await ws.send(json.dumps({"type": "response", "class": "string", "code": 429,
                                              "body": "Too many requests"}))
                    continue
                await ws.send(json.dumps({"type": "response", "class": "SessionResponse", "code": 200,
                                          "body": {"connected": True, "newSession": True}}))
            elif m["action"] == "onMessage":
                await ws.send(json.dumps({"type": "message", "class": "StructuredMessage", "code": 200,
                                          "body": {"direction": "Inbound", "type": "Text", "text": m["message"]["text"]}}))
                await asyncio.sleep(0.4)
                if roll(ava, a.ava_limit):
                    txt = "Sure! What size would you like?"
                elif a.silent:
                    continue
                else:
                    txt = "Sorry, something went wrong."
                await ws.send(json.dumps({"type": "message", "class": "StructuredMessage", "code": 200,
                                          "body": {"direction": "Outbound", "type": "Text", "text": txt}}))
            elif m["action"] == "closeSession":
                await ws.close()
    except websockets.exceptions.ConnectionClosed:
        pass


async def main():
    async with websockets.serve(handler, "127.0.0.1", a.port):
        print(f"mock web messaging on :{a.port}", flush=True)
        await asyncio.Future()

asyncio.run(main())
