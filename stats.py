"""
stats.py (Person D): real-time server metrics for monitoring and debugging.

For each protocol ("ws" = WebSocket, "sse" = HTTP + SSE) it tracks:
  - active connections right now, and how many in each room
  - totals: messages and bytes received ("in") and sent to clients ("out")
  - rates over the last WINDOW seconds (messages/s and bytes/s)

  GET /stats        the numbers as JSON
  GET /stats/page   a dashboard that refreshes every second

main.py and sse.py call record() once per message. Connections are not counted
separately: they are read straight from the server's own lists of open sockets.
"""
import time
from collections import deque
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

import db

PAGE = Path(__file__).with_name("stats.html")
WINDOW = 10                 # seconds used to compute the rates
START = time.time()
PROTOCOLS = ("ws", "sse")

totals = {p: {"msgs_in": 0, "msgs_out": 0, "bytes_in": 0, "bytes_out": 0} for p in PROTOCOLS}
recent = deque()            # (time, protocol, direction, nbytes) for the last WINDOW seconds
ws_clients = {}             # set by setup(): main.py's  room -> list of WebSockets
sse_streams = {}            # set by setup(): sse.py's   room -> set of open streams


def record(protocol, direction, nbytes):
    """Count one message. direction is "in" (server received it) or "out" (sent to one client)."""
    totals[protocol]["msgs_" + direction] += 1
    totals[protocol]["bytes_" + direction] += nbytes
    now = time.time()
    recent.append((now, protocol, direction, nbytes))
    forget_old(now)


def forget_old(now):
    """Drop entries older than WINDOW seconds, so `recent` only holds the rate window."""
    while recent and recent[0][0] < now - WINDOW:
        recent.popleft()


def snapshot():
    """Everything the dashboard shows, as one dict."""
    now = time.time()
    forget_old(now)
    rates = {p: {"msgs_in": 0.0, "msgs_out": 0.0, "bytes_in": 0.0, "bytes_out": 0.0} for p in PROTOCOLS}
    for _, protocol, direction, nbytes in recent:
        rates[protocol]["msgs_" + direction] += 1 / WINDOW
        rates[protocol]["bytes_" + direction] += nbytes / WINDOW

    ws_rooms = {room: len(socks) for room, socks in ws_clients.items() if socks}
    sse_rooms = {room: len(qs) for room, qs in sse_streams.items() if qs}
    stored = db.con.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
    return {
        "uptime_s": int(now - START),
        "connections": {"ws": sum(ws_rooms.values()), "sse": sum(sse_rooms.values())},
        "rooms": {"ws": ws_rooms, "sse": sse_rooms},
        "totals": totals,
        "rates_per_s": {p: {k: round(v, 1) for k, v in r.items()} for p, r in rates.items()},
        "window_s": WINDOW,
        "stored_messages": stored,
    }


def setup(app: FastAPI, clients, sse_subscribers):
    """Add the stats routes. Takes main.py's WebSocket lists and sse.py's stream lists."""
    global ws_clients, sse_streams
    ws_clients, sse_streams = clients, sse_subscribers

    @app.get("/stats")
    async def stats_json():
        return snapshot()

    @app.get("/stats/page")
    async def stats_page():
        return HTMLResponse(PAGE.read_text(encoding="utf-8"))
