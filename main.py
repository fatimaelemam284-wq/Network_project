import json, time, uuid
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import db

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
        except Exception:
            remove_client(room, c)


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
        await ws.send_text(json.dumps(m))
    clients.setdefault(room, []).append(ws)      # TEAMMATE
    if user:                                     # NEW
        online.setdefault(room, {})[user] = ws

    try:                                         # TEAMMATE
        while True:
            try:                                 # CHANGED: ignore bad JSON
                m = json.loads(await ws.receive_text())
            except json.JSONDecodeError:
                continue
            if not isinstance(m, dict) or "text" not in m:   # NEW
                continue
            m["id"] = m.get("id") or str(uuid.uuid4())       # TEAMMATE
            m["ts"] = int(time.time())                       # TEAMMATE
            m["room"] = room                                 # TEAMMATE
            m["from"] = user or m.get("from", "anonymous")   # NEW: server sets sender
            if db.save(m):
                for c in list(clients[room]):
                    try:
                        await c.send_text(json.dumps(m))
                    except Exception:
                        if c in clients[room]:
                            clients[room].remove(c)
    except WebSocketDisconnect:
        if ws in clients.get(room, []):
            clients[room].remove(ws)                                  # CHANGED
    finally:                                     # NEW: runs on every exit
        remove_client(room, ws)
