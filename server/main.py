import json, time, uuid, secrets
from pathlib import Path
from pydantic import BaseModel
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import HTMLResponse
import db
import stats, sse                                # D: server metrics + second protocol

BASE = Path(__file__).parent                     # folder of this file, so the server can start from anywhere

app = FastAPI()
clients = {}   # room -> list of connected websockets
online = {}    # room -> {username: websocket}, who is connected now
tokens = {}    # login token -> username


class Creds(BaseModel):                          # username + password come in the body, never the URL
    u: str
    p: str


@app.get("/")
def home():
    return HTMLResponse((BASE.parent /"client" / "index.html").read_text(encoding="utf-8"))

@app.post("/register")
def register(c: Creds):
    return {"ok": db.register(c.u.strip(), c.p)}

@app.post("/login")
def login(c: Creds):
    u = c.u.strip()
    if not db.login(u, c.p):
        return {"ok": False}
    token = secrets.token_urlsafe(16)            # random, unguessable
    tokens[token] = u
    return {"ok": True, "token": token, "u": u}

@app.get("/rooms")                               # chat list across devices
def rooms(token: str = ""):
    user = tokens.get(token)
    if not user:
        raise HTTPException(status_code=401, detail="Login required")
    return {"rooms": list(db.rooms_for(user))}


def can_join(user, room):
    """dm: and grp: rooms are only for the users named in the room.
    home:alice is alice's own notification channel."""
    if room.startswith(("dm:", "grp:")):
        return user in sse.members(room)
    if room.startswith("home:"):
        return room == "home:" + user
    return True


# cleanup helper, forgets a socket when a user leaves or dies
def remove_client(room, ws):
    if ws in clients.get(room, []):
        clients[room].remove(ws)
    users = online.get(room, {})
    for name in [n for n, w in users.items() if w is ws]:
        del users[name]


# sends to everyone; one dead phone can't stop the others
async def broadcast(room, m):
    text = json.dumps(m)
    for c in list(clients.get(room, [])):
        try:
            await c.send_text(text)
            stats.record("ws", "out", len(text.encode()))
        except Exception:
            remove_client(room, c)
    # tell each member's home socket about the room, so a chat someone else started appears by itself
    note = json.dumps({"type": "room", "room": room})
    for user in sse.members(room):
        for c in list(clients.get("home:" + user, [])):
            try:
                await c.send_text(note)
            except Exception:
                remove_client("home:" + user, c)
    sse.publish(m)                               # D: also deliver to HTTP + SSE phones


stats.setup(app, clients, online, sse.snapshot)  # D: adds /stats and /stats/page
sse.setup(app, broadcast, tokens, can_join)      # D: adds /sse, /sse/stream and /sse/send (same login and rooms)


@app.websocket("/chat")
async def chat(ws: WebSocket, room: str = "general", since: int = 0,
               token: str = ""):
    await ws.accept()
    user = tokens.get(token)                     # the username comes ONLY from the token
    if not user:
        await ws.send_text(json.dumps({"type": "error", "reason": "Login required"}))
        await ws.close(code=4003)
        return
    if not can_join(user, room):
        await ws.send_text(json.dumps({"type": "error", "reason": "Not a member"}))
        await ws.close(code=4003)
        return

    # same user reconnecting (e.g. phone lost Wi-Fi): the new connection replaces the old one
    old = online.get(room, {}).get(user)
    if old is not None:
        remove_client(room, old)
        try:
            await old.close(code=4000)
        except Exception:
            pass

    await ws.send_text(json.dumps({"type": "joined"}))

# Missed messages. Others can send while we are replaying, so ask the database again until
    # nothing new is left. There is no await between that last query and joining the list below,
    # so no message can fall in the gap.
    sent = set()
    while missed := [m for m in db.history(room, since) if m["id"] not in sent]:
        for m in missed:
            text = json.dumps(m)
            await ws.send_text(text)
            sent.add(m["id"])
            stats.record("ws", "out", len(text.encode()))
    clients.setdefault(room, []).append(ws)
    online.setdefault(room, {})[user] = ws

    try:
        while True:
            try:
                raw = await ws.receive_text()
                m = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(m, dict) and m.get("type") == "ping":
                await ws.send_text(json.dumps({"type": "pong"}))   # heartbeat, not a chat message
                continue
            stats.record("ws", "in", len(raw.encode()))
            if not isinstance(m, dict) or not isinstance(m.get("text"), str):
                continue                         # text must be a string
            m["id"] = str(m.get("id") or uuid.uuid4())

            m["ts"] = int(time.time())
            m["room"] = room
            m["from"] = user                     # server sets the sender, no impersonation
            m["type"] = "msg"
            if db.save(m):
                await broadcast(room, m)
    except WebSocketDisconnect:
        pass
    finally:
        remove_client(room, ws)                  # only this socket is removed