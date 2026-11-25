# Network_project
## Database and Reliability (Member C)

**Storage:** SQLite (`db.py`), file `chat.db`
- `users(username PRIMARY KEY, pw)`: passwords stored as SHA-256 hashes
- `messages(id PRIMARY KEY, sender, room, text, ts)`

**Message format (JSON):** `{id, type, from, room, text, ts}`

**No duplication:** `id` is the primary key and `INSERT OR IGNORE` rejects repeats. The server broadcasts only if the save succeeded. The client also skips IDs it has already seen.

**No message loss:** every message is saved before it is broadcast.

**Sync on reconnect:** the client remembers the last timestamp it received. On reconnect it sends `since=<ts>`, and the server replies with every missed message from the database. The page reconnects automatically after 1 second.

**Group chat:** the `room` field separates chats. The server keeps a list of connections per room and broadcasts only within that room.
## Server: usernames and disconnects (Part A)
- Network/Link: server listens on 0.0.0.0:3000 so phones on the same Wi-Fi reach the laptop by its IP.
- Transport: one WebSocket (TCP) connection per phone; many clients handled at once.
- Transport: pings every 15 s and drops dead connections (--ws-ping-interval / --ws-ping-timeout).
- Application: JSON messages over WebSocket with id, from, text, ts, room.
- Usernames are unique per room (online dictionary checked before joining); duplicates get close code 4001.
- The server sets "from" itself, so a client cannot impersonate someone else.
- Disconnects: a finally block removes only the leaving user; other clients keep working.
- No duplicates: id checked in db.save (INSERT OR IGNORE); only new messages are broadcast.