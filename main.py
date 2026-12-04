import json, time, uuid
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import db
import stats, sse                                # D: server metrics + second protocol (HTTP + SSE)

app = FastAPI()
clients = {}   # TEAMMATE: room -> list of connected websockets
online = {}    # NEW: room -> {username: websocket}, who is connected now


@app.get("/")                                    # TEAMMATE
def home():
    return HTMLResponse(open("index.html").read())

@app.post("/register")                           # TEAMMATE
def register(u: str, p: str):
    return {"ok": db.register(u, p)}

@app.post("/login")                              # TEAMMATE
def login(u: str, p: str):
    return {"ok": db.login(u, p)}


# NEW: cleanup helper, forgets a socket when a user leaves or dies
def remove_client(room, ws):
    if ws in clients.get(room, []):
        clients[room].remove(ws)
    users = online.get(room, {})
    for name in [n for n, w in users.items() if w is ws]:
        del users[name]


# NEW: sends to everyone; one dead phone can't stop the others
async def broadcast(room, m):
    text = json.dumps(m)
    for c in list(clients.get(room, [])):
        try:
            await c.send_text(text)
            stats.record("ws", "out", len(text.encode()))   # D: count each message sent
        except Exception:
            remove_client(room, c)
    sse.publish(m)                               # D: also deliver to phones using HTTP + SSE


stats.setup(app, clients, sse.subscribers)       # D: adds /stats and /stats/page
sse.setup(app, broadcast)                        # D: adds /sse, /sse/stream and /sse/send


@app.websocket("/chat")                          # TEAMMATE
async def chat(ws: WebSocket, room: str = "general", since: int = 0,
               user: str = ""):                  # CHANGED: added user
    user = user.strip()                          # NEW
    await ws.accept()                            # TEAMMATE

    # NEW: refuse a username that is already connected in this room
    if user and user in online.get(room, {}):
        await ws.send_text(json.dumps({"type": "error", "reason": "Username taken"}))
        await ws.close(code=4001)
        return
    if user:                                     # NEW: tell the page the name was accepted
        await ws.send_text(json.dumps({"type": "joined"}))

    for m in db.history(room, since):            # TEAMMATE
        text = json.dumps(m)
        await ws.send_text(text)
        stats.record("ws", "out", len(text.encode()))   # D: count replayed messages too, like SSE
    clients.setdefault(room, []).append(ws)      # TEAMMATE
    if user:                                     # NEW
        online.setdefault(room, {})[user] = ws

    try:                                         # TEAMMATE
        while True:
            try:                                 # CHANGED: ignore bad JSON
                raw = await ws.receive_text()                    # D: keep the raw text...
                stats.record("ws", "in", len(raw.encode()))      # D: ...to count bytes received
                m = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(m, dict) or "text" not in m:   # NEW
                continue
            m["id"] = m.get("id") or str(uuid.uuid4())       # TEAMMATE
            m["ts"] = int(time.time())                       # TEAMMATE
            m["room"] = room                                 # TEAMMATE
            m["from"] = user or m.get("from", "anonymous")   # NEW: server sets sender
            if db.save(m):
                await broadcast(room, m)         # D: one fan-out for WebSocket + SSE phones
    except WebSocketDisconnect:
        if ws in clients.get(room, []):
            clients[room].remove(ws)                                  # CHANGED
    finally:                                     # NEW: runs on every exit
        remove_client(room, ws)
