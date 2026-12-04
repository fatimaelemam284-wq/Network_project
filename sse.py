"""
sse.py (Person D): the second application-layer protocol, HTTP + Server-Sent Events.

Protocol 1 (main.py) gives each phone ONE WebSocket: a full-duplex TCP connection
that carries messages in both directions.

Protocol 2 (this file) splits the two directions over plain HTTP:
  phone -> server   one HTTP POST per message           POST /sse/send
  server -> phone   one HTTP response that never ends   GET  /sse/stream
                    The server keeps writing events to it in the text/event-stream format:
                        id: 1731300000                 <- message ts, the browser sends it back on reconnect
                        data: {"id": "...", "type": "msg", "from": "ali", "room": "general", ...}
                        (blank line = end of one event)

Both protocols use the same JSON message, the same database and the same rooms,
so a WebSocket phone and an SSE phone can chat with each other.
"""
import asyncio, json, time, uuid
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

import db
import stats

PAGE = Path(__file__).with_name("sse.html")
KEEPALIVE = 15        # seconds of silence before we send a comment line, so idle streams stay open
subscribers = {}      # room -> set of asyncio.Queue, one queue per open SSE stream


def publish(m):
    """Give a saved message to every SSE stream in its room. main.broadcast() calls this."""
    for q in subscribers.get(m["room"], ()):
        q.put_nowait(m)


def encode(m):
    """One message as one SSE event, counted in the stats as an outgoing SSE message."""
    text = f"id: {m['ts']}\ndata: {json.dumps(m)}\n\n"
    stats.record("sse", "out", len(text.encode()))
    return text


def setup(app: FastAPI, broadcast):
    """Add the SSE routes. broadcast is main.py's fan-out: WebSocket clients + publish()."""

    @app.get("/sse")
    async def page():
        return HTMLResponse(PAGE.read_text(encoding="utf-8"))

    @app.get("/sse/stream")
    async def stream(request: Request, room: str = "general", since: int = 0):
        # When EventSource reconnects by itself it sends back the last id it got (a ts),
        # so we resume from there instead of the since= in the URL.
        last = request.headers.get("last-event-id", "")
        if last.isdigit():
            since = int(last)

        async def events():
            q = asyncio.Queue()
            subscribers.setdefault(room, set()).add(q)   # subscribe first so nothing slips in during history
            try:
                yield "retry: 1000\n\n"                    # tell the browser: reconnect after 1 s if cut off
                sent = set()
                for m in db.history(room, since):          # missed messages, from the database
                    sent.add(m["id"])
                    yield encode(m)
                while True:                                # live messages
                    try:
                        m = await asyncio.wait_for(q.get(), KEEPALIVE)
                    except asyncio.TimeoutError:
                        yield ": ping\n\n"                 # comment line: ignored by the browser
                        continue
                    if m["id"] not in sent:                # already sent as history -> skip duplicate
                        yield encode(m)
            finally:                                       # runs when the phone disconnects
                subscribers[room].discard(q)

        return StreamingResponse(events(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache"})

    @app.post("/sse/send")
    async def send(request: Request):
        body = await request.body()
        stats.record("sse", "in", len(body))
        try:
            m = json.loads(body)
        except ValueError:
            return JSONResponse({"ok": False, "error": "bad JSON"}, status_code=400)
        if not isinstance(m, dict) or not str(m.get("text", "")).strip():
            return JSONResponse({"ok": False, "error": "text is required"}, status_code=400)

        msg = {                                            # the team's agreed message format
            "id": str(m.get("id") or uuid.uuid4()),        # the phone picks the id so a retry keeps it
            "type": "msg",
            "from": str(m.get("from") or "anonymous"),
            "room": str(m.get("room") or "general"),
            "text": str(m["text"]),
            "ts": int(time.time()),                        # server time, same as main.py
        }
        if db.save(msg):                                   # False = id already stored (a retry): don't send twice
            await broadcast(msg["room"], msg)
        return {"ok": True, "id": msg["id"]}
