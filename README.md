# Network_project: Real-Time Messaging System (CSEN 503)
A chat app where a laptop is the server and phones are clients on the same Wi-Fi.
It supports two protocols (WebSocket and HTTP + SSE), registration and login,
message history across devices, and group chat.

## Members
- A: Judy Abdelhady, server, login and usernames
- B: Habiba Hassan, phone page
- C: Zeina Samir, database
- D: Fatima Alzahraa, SSE, stats, performance tests

## How to run
1. `python -m pip install -r requirements.txt`
2. `python -m uvicorn main:app --host 0.0.0.0 --port 3000 --ws-ping-interval 5 --ws-ping-timeout 5`
3. On a phone on the same Wi-Fi, open `http://<laptop IP>:3000` (the server prints the address).
   Other pages: `/sse` (HTTP + SSE), `/stats/page` (live dashboard).

## Folder layout
- `main.py`: WebSocket server, login, rooms
- `db.py`: SQLite storage (users, messages)
- `sse.py`, `sse.html`: second protocol (HTTP + SSE)
- `stats.py`, `stats.html`: live server statistics
- `index.html`: phone chat page
- `perf_test.py`: performance tests
- `requirements.txt`: dependencies

## Database and Reliability (Member C)

**Storage:** SQLite (`db.py`), file `chat.db`
- `users(username PRIMARY KEY, pw)`: passwords stored as SHA-256 hashes
- `messages(id PRIMARY KEY, sender, room, text, ts)`

**Message format (JSON):** `{id, type, from, room, text, ts}`

**No duplication:** `id` is the primary key and `INSERT OR IGNORE` rejects repeats. The server broadcasts only if the save succeeded. The client also skips IDs it has already seen.

**No message loss:** every message is saved before it is broadcast.

**Sync on reconnect:** the client remembers the last timestamp it received. On reconnect it sends `since=<ts>`, and the server replies with every missed message from the database. The page reconnects automatically after 1 second.

**Group chat:** the `room` field separates chats. The server keeps a list of connections per room and broadcasts only within that room.
## Server: login, usernames and disconnects (Part A)
- Network/Link: the server listens on 0.0.0.0:3000, so phones on the same Wi-Fi reach the laptop by its IP.
- Transport: one WebSocket (TCP) connection per phone; many clients are handled at once.
- Transport: the server pings every 5 s and drops a connection that does not answer within 5 s (`--ws-ping-interval 5 --ws-ping-timeout 5`), so a cut-off phone disappears from the connection count within about 10 s.
- Application: JSON messages over WebSocket with `type, id, from, room, text, ts`.
- Login: `POST /login` (JSON body, never the URL) returns a random token. `/chat` takes the username from the token, so a client cannot impersonate someone else. A bad token gets close code 4003.
- Private rooms: only the two users of a `dm:` room and members of a `grp:` room can join (close code 4003).
- Reconnect: the same user reconnecting replaces the old connection, so a dropped phone can rejoin immediately.
- Validation: messages whose `text` is not a string are ignored; the server sets `from`, `ts`, `room` and `type`.
- History across devices: `GET /rooms?token=...` lists the user's chats, so a new phone sees them after login.
- Disconnects: a `finally` block removes only the leaving socket; other clients keep working.
- No duplicates: ids are checked in `db.save` (INSERT OR IGNORE); only new messages are broadcast.

## Second protocol, stats and performance (Part D)
**Run:** install once with `python -m pip install -r requirements.txt`, then start `python -m uvicorn main:app --host 0.0.0.0 --port 3000 --ws-ping-interval 5 --ws-ping-timeout 5`. The server prints the laptop's Wi-Fi address for phones: `http://<laptop IP>:3000` (WebSocket), `/sse` (HTTP + SSE) and `/stats/page` (dashboard). It warns if `--host 0.0.0.0` is missing, because then phones can't connect.

**Protocol 2: HTTP + Server-Sent Events** (`sse.py`, page `sse.html`)
- Phone to server: `POST /sse/send` with the same JSON message, one HTTP request per message.
- Server to phone: `GET /sse/stream?room=...` is one HTTP response that never ends. Each message is written as an event: `id: <ts>` then `data: <json>` then a blank line.
- Same message format, database and rooms as WebSocket, so WebSocket and SSE phones chat together. `main.broadcast()` is the single fan-out: it sends to WebSocket clients and calls `sse.publish()`.
- Reconnect: the browser's `EventSource` reconnects by itself after 1 s (`retry: 1000`) and sends `Last-Event-ID` (the last ts it got). The server replays everything newer from the database.
- No duplicates: the phone picks the message id and retries a failed POST with the same id. `db.save` ignores known ids, the stream skips ids it already sent as history, and the page skips ids already on screen.
- No loss: an unconfirmed message stays in the page's `pending` list and is re-sent until the server echoes it back.
- Idle streams get a `: ping` comment every 15 s so they are not dropped.

**WebSocket vs HTTP + SSE**
- WebSocket: one full-duplex TCP connection. After one handshake, each message is a small frame in either direction.
- HTTP + SSE: two one-way channels. Every send is a full HTTP request with its own headers. Receiving is server push over a normal HTTP response, with reconnect and resume built into the browser.

**Server stats** (`stats.py`, `/stats` as JSON, `/stats/page` dashboard refreshing every second)
- Active connections per protocol and per room, read from the server's own socket lists.
- Messages and bytes in/out per protocol, plus rates over the last 10 s. "Out" includes missed messages replayed after a reconnect. Bytes are the message text only, not HTTP or WebSocket headers.
- Number of messages stored in the database.

**Performance tests** (`perf_test.py`, run while the server is up)
- `python perf_test.py` (same laptop) or `python perf_test.py --host <server IP>` (another laptop on the Wi-Fi).
- Test 1, latency per protocol: N messages sent one at a time; time until each comes back through the server, WebSocket vs SSE.
- Test 2, scalability: 1/5/10/25/50 WebSocket clients in one room; time until every client gets every message. `received x/y` also checks for loss.
- Network conditions: run test 1 near the router and far from it. The SSE page also shows the delivery time under each of your own messages, so phones can be measured too.
- Test messages go to rooms named `perf-...`; delete `chat.db` before the demo for a clean history.