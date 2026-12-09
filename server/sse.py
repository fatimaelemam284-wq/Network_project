"""
sse.py (Person D): the second application-layer protocol, HTTP + Server-Sent Events.

Protocol 1 (main.py) uses WebSockets: full-duplex TCP connections that carry
messages in both directions.

Protocol 2 (this file) splits the two directions over plain HTTP:
  phone -> server   one HTTP POST per message            POST /sse/send
                    header  Authorization: Bearer <token from POST /login>
                    body    {"id": "...", "type": "msg", "room": "dm:ali:sara", "text": "hi"}
  server -> phone   one HTTP response that never ends    GET  /sse/stream?token=...&since=...
                    The server keeps writing events to it in the text/event-stream format:
                        id: 1731300000                 <- message ts, the browser sends it back on reconnect
                        data: {"id": "...", "type": "msg", "from": "ali", "room": "...", ...}
                        (blank line = end of one event)

Login works like the WebSocket side: the token is required, the sender ("from") is taken
from the token and never from the message, and only members can read or post in a dm:
or grp: room (main.py's can_join). EventSource cannot send headers, so the stream takes
the token in the URL, like /chat does.

One stream per phone carries every dm:/grp: chat the user is in, including chats that
other people start later. With room=... the stream follows that one room instead
(the performance tests use this).

Both protocols use the same JSON message, the same database and the same rooms,
so a WebSocket phone and an SSE phone can chat with each other.
"""
import asyncio, json, time, uuid
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

import db
import stats

PAGE = Path(__file__).parent.parent / "client" / "sse.html"
KEEPALIVE = 5         # seconds of silence before a ping event. It keeps idle streams open, and the
                      # page reconnects when it hears nothing for 12 s (a dead stream after airplane mode)
streams = {}          # one entry per open stream: asyncio.Queue -> (username, room, or None = all my chats)


def members(room):
    """The users named in a room: dm:ali:sara -> ali, sara; grp:team:ali,omar,sara -> the three."""
    parts = room.split(":")
    if parts[0] == "dm":
        return parts[1:3]
    if parts[0] == "grp":
        return parts[-1].split(",")
    return []


def publish(m):
    """Give a saved message to every SSE stream that should see it. main.broadcast() calls this."""
    for q, (user, room) in list(streams.items()):
        if room == m["room"] or (room is None and user in members(m["room"])):
            q.put_nowait(m)


def snapshot():
    """For the stats page: how many streams are open, how many follow each room, and whose they are."""
    rooms = {}
    for user, room in list(streams.values()):
        for r in [room] if room else db.rooms_for(user):
            rooms[r] = rooms.get(r, 0) + 1
    return len(streams), rooms, {user for user, _ in streams.values()}


def encode(m):
    """One message as one SSE event, counted in the stats as an outgoing SSE message."""
    text = f"id: {m['ts']}\ndata: {json.dumps(m)}\n\n"
    stats.record("sse", "out", len(text.encode()))
    return text


def refuse(reason):
    """A stream that is not allowed: one 'refused' event with the reason, then the response ends.
    The page closes its EventSource when it sees it (like close code 4003 on the WebSocket side)."""
    async def events():
        yield f"event: refused\ndata: {json.dumps({'reason': reason})}\n\n"
    return StreamingResponse(events(), media_type="text/event-stream")


def error(status, reason):
    return JSONResponse({"ok": False, "error": reason}, status_code=status)


def setup(app: FastAPI, broadcast, tokens, can_join):
    """Add the SSE routes. From main.py: broadcast() sends to WebSocket clients and calls publish(),
    tokens maps a login token to its username, and can_join(user, room) is the membership rule."""

    @app.get("/sse")
    async def page():
        return HTMLResponse(PAGE.read_text(encoding="utf-8"))

    @app.get("/sse/stream")
    async def stream(request: Request, token: str = "", room: str = "", since: int = 0):
        user = tokens.get(token)
        if not user:
            return refuse("Login required")
        if room and not can_join(user, room):
            return refuse("Not a member")

        # When EventSource reconnects by itself it sends back the last id it got (a ts),
        # so we resume from there instead of the since= in the URL.
        last = request.headers.get("last-event-id", "")
        if last.isdigit():
            since = int(last)

        async def events():
            q = asyncio.Queue()
            streams[q] = (user, room or None)              # subscribe first so nothing slips in during history
            try:
                yield "retry: 1000\n\n"                    # tell the browser: reconnect after 1 s if cut off
                rooms = [room] if room else db.rooms_for(user)
                missed = [m for r in rooms for m in db.history(r, since)]
                missed.sort(key=lambda m: m["ts"])         # oldest first across all chats, so Last-Event-ID
                sent = set()                               # never skips an older message in another chat
                for m in missed:
                    sent.add(m["id"])
                    yield encode(m)
                while True:                                # live messages
                    try:
                        m = await asyncio.wait_for(q.get(), KEEPALIVE)
                    except asyncio.TimeoutError:
                        yield "event: ping\ndata: {}\n\n"  # "still here"; not a chat message
                        continue
                    if m["id"] not in sent:                # already sent as history -> skip duplicate
                        yield encode(m)
            finally:                                       # runs when the phone disconnects
                streams.pop(q, None)

        return StreamingResponse(events(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache"})

    @app.post("/sse/send")
    async def send(request: Request):
        body = await request.body()
        stats.record("sse", "in", len(body))
        auth = request.headers.get("authorization", "")
        user = tokens.get(auth.removeprefix("Bearer ").strip())
        if not user:
            return error(401, "Login required")
        try:
            m = json.loads(body)
        except ValueError:
            return error(400, "bad JSON")
        if not isinstance(m, dict) or not isinstance(m.get("text"), str) or not m["text"].strip():
            return error(400, "text must be a non-empty string")
        room = m.get("room")
        if not isinstance(room, str) or not room:
            return error(400, "room is required")
        if not can_join(user, room):
            return error(403, "Not a member")

        msg = {                                            # the team's agreed message format
            "id": str(m.get("id") or uuid.uuid4()),        # the phone picks the id so a retry keeps it
            "type": "msg",
            "from": user,                                  # from the token: nobody can post as someone else
            "room": room,
            "text": m["text"],                             # exactly as typed, never trimmed
            "ts": int(time.time()),                        # server time, same as main.py
        }
        if db.save(msg):                                   # False = id already stored (a retry): don't send twice
            await broadcast(room, msg)
        return {"ok": True, "id": msg["id"]}
