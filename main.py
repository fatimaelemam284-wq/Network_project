import json, time, uuid
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import db

app = FastAPI()
clients = []

@app.get("/")
def home():
    return HTMLResponse(open("index.html").read())

@app.post("/register")
def register(u: str, p: str):
    return {"ok": db.register(u, p)}

@app.post("/login")
def login(u: str, p: str):
    return {"ok": db.login(u, p)}

@app.websocket("/chat")
async def chat(ws: WebSocket, since: int = 0):
    await ws.accept()
    for m in db.history("general", since):
        await ws.send_text(json.dumps(m))
    clients.append(ws)
    try:
        while True:
            m = json.loads(await ws.receive_text())
            m["id"] = m.get("id") or str(uuid.uuid4())
            m["ts"] = int(time.time())
            if db.save(m):
                for c in clients:
                    await c.send_text(json.dumps(m))
    except WebSocketDisconnect:
        clients.remove(ws)