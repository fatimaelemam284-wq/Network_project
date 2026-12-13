# Network_project: Real-Time Messaging System (CSEN 503)
A chat app where a laptop is the server and phones are clients on the same Wi-Fi.
It supports two protocols (WebSocket and HTTP + SSE), registration and login,
message history across devices, and group chat.

## Members
- A: Judy Abdelhady, server, login and usernames
- B: Habiba Hassan, phone page
- C: Fatima Alzahraa, database
- D: Zeina Samir , SSE, stats, performance tests

## How to run
1. `python -m pip install -r requirements.txt`
2. `python -m uvicorn main:app --app-dir server --host 0.0.0.0 --port 3000 --ws-ping-interval 5 --ws-ping-timeout 5`
3. On a phone on the same Wi-Fi, open `http://<laptop IP>:3000` (the server prints the address).
   Other pages: `/sse` (HTTP + SSE), `/stats/page` (live dashboard).

## Folder layout
- `server/`: everything that runs on the laptop
  - `main.py`: WebSocket server, login, rooms
  - `db.py`: SQLite storage (users, messages); creates `server/chat.db`
  - `sse.py`: second protocol (HTTP + SSE)
  - `stats.py`: live server statistics
- `client/`: pages served to the phones
  - `index.html`: phone chat page (WebSocket)
  - `sse.html`: phone chat page (HTTP + SSE)
  - `stats.html`: statistics dashboard
- `tests/perf_test.py`: performance tests (`python tests/perf_test.py`)
- `docs/Design Document.pdf`: design document
- `requirements.txt`: dependencies

## Database and Reliability (Member C)

**Storage:** SQLite (`db.py`), file `chat.db`
- `users(username PRIMARY KEY, pw)`: passwords stored as salted PBKDF2-SHA256 hashes (`salt:hash`, 200,000 iterations)
- `messages(id PRIMARY KEY, sender, room, text, ts)`

**Message format (JSON):** `{id, type, from, room, text, ts}`

**No duplication:** `id` is the primary key and `INSERT OR IGNORE` rejects repeats. The server broadcasts only if the save succeeded. The client also skips IDs it has already seen.

**No message loss:** every message is saved before it is broadcast.

**Sync on reconnect:** the client remembers the last timestamp it received. On reconnect it sends `since=<ts>`, and the server replies with every missed message from the database. The page reconnects automatically after 1 second.

**Group chat:** the `room` field separates chats. The server keeps a list of connections per room and broadcasts only within that room.
## Server: login, usernames and disconnects (Part A)
- Network/Link: the server listens on 0.0.0.0:3000, so phones on the same Wi-Fi reach the laptop by its IP.
- Transport: one WebSocket (TCP) connection per chat, plus one `home:<username>` connection per logged-in phone; many clients are handled at once.
- Transport: the server pings every 5 s and drops a connection that does not answer within 5 s (`--ws-ping-interval 5 --ws-ping-timeout 5`), so a cut-off phone disappears from the connection count within about 10 s.
- Application: JSON messages over WebSocket with `type, id, from, room, text, ts`.
- Login: `POST /login` (JSON body, never the URL) returns a random token. `/chat` takes the username from the token, so a client cannot impersonate someone else. A bad token gets close code 4003.
- Private rooms: only the two users of a `dm:` room and members of a `grp:` room can join (close code 4003).
- Reconnect: the same user reconnecting replaces the old connection, so a dropped phone can rejoin immediately.
- Validation: messages whose `text` is not a string are ignored; the server sets `from`, `ts`, `room` and `type`.
- History across devices: `GET /rooms?token=...` lists the user's chats, so a new phone sees them after login.
- New chats: after saving a message, the server sends `{"type": "room"}` to each member's `home:` connection, so a chat started by someone else appears without a reload.
- Dead connections (phone side): the page sends `{"type": "ping"}` every 4 s, the server answers `{"type": "pong"}`, and after 12 s of silence the page opens a new connection.
- Reconnect without gaps: the server replays from the database until nothing new is left, then adds the socket to the live list.
- Disconnects: a `finally` block removes only the leaving socket; other clients keep working.
- No duplicates: ids are checked in `db.save` (INSERT OR IGNORE); only new messages are broadcast.

## Second protocol, stats and performance (Part D)
**Run:** install once with `python -m pip install -r requirements.txt`, then start the server from the project folder: `python -m uvicorn main:app --app-dir server --host 0.0.0.0 --port 3000 --ws-ping-interval 5 --ws-ping-timeout 5`. The server prints the laptop's Wi-Fi address for phones: `http://<laptop IP>:3000` (WebSocket), `/sse` (HTTP + SSE) and `/stats/page` (dashboard). It warns if `--host 0.0.0.0` is missing, because then phones can't connect.

**Protocol 2: HTTP + Server-Sent Events** (`server/sse.py`, page `client/sse.html`: the whole chat with login, DMs and groups)
- Login: the same `POST /login` token as the WebSocket side. The sender (`from`) is taken from the token, never from the message, and only members can read or post in a `dm:` or `grp:` room (`can_join` in `main.py`).
- Phone to server: `POST /sse/send`, one HTTP request per message. Header `Authorization: Bearer <token>`, body `{"id", "type": "msg", "room", "text"}`. Answers: `200 {"ok": true, "id"}`, `401` not logged in, `403` not a member, `400` bad message.
- Server to phone: `GET /sse/stream?token=...&since=<ts>` is one HTTP response that never ends. Each message is written as an event: `id: <ts>` then `data: <json>` then a blank line. One stream per phone carries all of the user's chats, including chats other people start later. (`room=...` follows a single room instead; the performance tests use it.) `EventSource` cannot send headers, so the token goes in the URL, like `/chat`.
- Refused stream (bad token or not a member): one `event: refused` with the reason, then the response ends and the page stops retrying, like close code 4003 on the WebSocket side.
- Same message format, database and rooms as WebSocket, so WebSocket and SSE phones chat together. `main.broadcast()` is the single fan-out: it sends to WebSocket clients and calls `sse.publish()`.
- Reconnect: the browser's `EventSource` reconnects by itself after 1 s (`retry: 1000`) and sends `Last-Event-ID` (the last ts it got). The server replays everything newer from the database, oldest first across all chats.
- Dead streams: the server sends `event: ping` every 5 s. If the page hears nothing for 12 s (for example after airplane mode), it opens a new stream. It also reconnects as soon as the browser reports the network is back (`online` event).
- No duplicates: the phone picks the message id and retries a failed POST with the same id. `db.save` ignores known ids, the stream skips ids it already sent as history, and the page skips ids already on screen.
- No loss: an unconfirmed message stays in the page's `pending` list and is re-sent until the server echoes it back.
- Text is sent exactly as typed (never trimmed) and shown with line breaks and tabs kept. On a phone, Enter adds a new line and the Send button sends; on a laptop, Enter sends and Shift+Enter adds a line.
- Known limit: the server only notices an SSE phone that vanished without closing (airplane mode) when TCP gives up on the unanswered pings, which can take much longer than the 10 s of the WebSocket ping. The phone side recovers within about 12 s.

**WebSocket vs HTTP + SSE**
- WebSocket: one full-duplex TCP connection. After one handshake, each message is a small frame in either direction.
- HTTP + SSE: two one-way channels. Every send is a full HTTP request with its own headers. Receiving is server push over a normal HTTP response, with reconnect and resume built into the browser.
- Dead-peer detection: WebSocket has ping/pong frames in both directions. SSE has no channel from phone to server, so only the phone can check the stream (the ping events).

**Server stats** (`server/stats.py`, page `client/stats.html`, `/stats` as JSON, `/stats/page` dashboard refreshing every second)
- Users online: logged-in users with at least one open connection, one per phone. This is the number to watch when a phone joins or drops; it falls by 1 within about 10 s when a WebSocket phone is cut off.
- Open connections per protocol and per room, read from the server's own socket lists. The phone page opens one WebSocket per chat plus one `home:` socket, so one phone holds several; the SSE page opens one stream per phone.
- Messages and bytes in/out per protocol, plus rates over the last 10 s. "Out" includes missed messages replayed after a reconnect. Bytes are the message text only, not HTTP or WebSocket headers.
- Number of messages stored in the database.

**Performance tests** (`tests/perf_test.py`, run while the server is up)
- `python tests/perf_test.py` (same laptop) or `python tests/perf_test.py --host <server IP>` (another laptop on the Wi-Fi).
- Test 1, latency per protocol: N messages sent one at a time; time until each comes back through the server, WebSocket vs SSE.
- Test 2, scalability: 1/5/10/25/50 WebSocket clients in one room; time until every client gets every message. `received x/y` also checks for loss.
- Network conditions: run test 1 near the router and far from it. The SSE page also shows the delivery time under each of your own messages, so phones can be measured too.
- Test messages go to rooms named `perf-...`; stop the server and delete `server/chat.db` before the demo for a clean history.
