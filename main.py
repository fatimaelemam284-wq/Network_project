from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI()
clients = []

@app.get("/")
def home():
    return HTMLResponse(open("index.html").read())

@app.websocket("/chat")
async def chat(ws: WebSocket):
    await ws.accept()
    clients.append(ws)
    try:
        while True:
            text = await ws.receive_text()
            for c in clients:
                await c.send_text(text)
    except WebSocketDisconnect:
        clients.remove(ws)