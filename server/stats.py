"""
stats.py (Person D): real-time server metrics for monitoring and debugging.

It tracks:
  - users online right now: logged-in users with at least one open connection.
    This is the "phones connected" number: the phone page opens one WebSocket per
    chat, so one phone can hold several sockets.
  - per protocol ("ws" = WebSocket, "sse" = HTTP + SSE): open connections, and how many in each room
  - totals: messages and bytes received ("in") and sent to clients ("out")
  - rates over the last WINDOW seconds (messages/s and bytes/s)

  GET /stats        the numbers as JSON
  GET /stats/page   a dashboard that refreshes every second

main.py and sse.py call record() once per message. Connections and users are not
counted separately: they are read straight from the server's own lists of open sockets.

On startup it also prints the addresses phones should open (the laptop's Wi-Fi IP).
"""
import socket, sys, time
from collections import deque
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

import db

PAGE = Path(__file__).parent.parent / "client" / "stats.html"
WINDOW = 10                 # seconds used to compute the rates
START = time.time()
PROTOCOLS = ("ws", "sse")

totals = {p: {"msgs_in": 0, "msgs_out": 0, "bytes_in": 0, "bytes_out": 0} for p in PROTOCOLS}
recent = deque()            # (time, protocol, direction, nbytes) for the last WINDOW seconds
ws_clients = {}             # set by setup(): main.py's  room -> list of WebSockets
ws_online = {}              # set by setup(): main.py's  room -> {username: WebSocket}
sse_info = lambda: (0, {}, set())   # set by setup(): sse.snapshot() -> (open streams, room -> streams, usernames)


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

    ws_all = {room: len(socks) for room, socks in ws_clients.items() if socks}
    ws_rooms = {room: n for room, n in ws_all.items() if not room.startswith("home:")}   # chats only    
    sse_count, sse_rooms, sse_users = sse_info()
    ws_users = {name for users in ws_online.values() for name in users}
    stored = db.con.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
    return {
        "uptime_s": int(now - START),
        "users_online": {"total": len(ws_users | sse_users), "ws": len(ws_users), "sse": len(sse_users)},
        "connections": {"ws": sum(ws_all.values()), "sse": sse_count},
        "rooms": {"ws": ws_rooms, "sse": sse_rooms},
        "totals": totals,
        "rates_per_s": {p: {k: round(v, 1) for k, v in r.items()} for p, r in rates.items()},
        "window_s": WINDOW,
        "stored_messages": stored,
    }


def lan_ip():
    """This laptop's IP on the Wi-Fi. Connecting a UDP socket sends no packets: it only
    makes the OS pick the network interface (and so the IP) it would route through."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"                      # no network at all
    finally:
        s.close()


def option(name, default):
    """The value of a uvicorn option such as --port, read from the command that started the server."""
    args = sys.argv
    for i, arg in enumerate(args):
        if arg == name and i + 1 < len(args):
            return args[i + 1]
        if arg.startswith(name + "="):
            return arg.split("=", 1)[1]
    return default


def show_urls():
    """Print what phones should open, so nobody has to run ipconfig during the demo."""
    host = option("--host", "127.0.0.1")         # uvicorn's own defaults
    port = option("--port", "8000")
    base = f"http://{lan_ip()}:{port}"
    print(f"\nPhones on the same Wi-Fi can open:\n"
          f"  WebSocket chat   {base}\n"
          f"  HTTP + SSE chat  {base}/sse\n"
          f"  Server stats     {base}/stats/page\n", flush=True)
    if host not in ("0.0.0.0", "::"):
        print(f"  WARNING: the server only listens on {host}, so phones cannot connect."
              f" Start it with --host 0.0.0.0\n", flush=True)


def setup(app: FastAPI, clients, online, sse_snapshot):
    """Add the stats routes. Takes main.py's WebSocket lists (sockets per room, users per room)
    and sse.snapshot, which describes the open SSE streams."""
    global ws_clients, ws_online, sse_info
    ws_clients, ws_online, sse_info = clients, online, sse_snapshot
    show_urls()

    @app.get("/stats")
    async def stats_json():
        return snapshot()

    @app.get("/stats/page")
    async def stats_page():
        return HTMLResponse(PAGE.read_text(encoding="utf-8"))
