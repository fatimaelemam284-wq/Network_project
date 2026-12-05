import sqlite3, hashlib, hmac, os
from pathlib import Path

con = sqlite3.connect(Path(__file__).parent / "chat.db", check_same_thread=False)
con.execute("CREATE TABLE IF NOT EXISTS users(username TEXT PRIMARY KEY, pw TEXT)")
con.execute("CREATE TABLE IF NOT EXISTS messages(id TEXT PRIMARY KEY, sender TEXT, room TEXT, text TEXT, ts INTEGER)")
con.commit()

ITERATIONS = 200_000

def _hash(p):
    """Random salt per user, then PBKDF2. Stored as 'salt:hash'."""
    salt = os.urandom(16)
    h = hashlib.pbkdf2_hmac("sha256", p.encode(), salt, ITERATIONS)
    return salt.hex() + ":" + h.hex()

def _check(p, stored):
    try:
        salt, h = stored.split(":")
        new = hashlib.pbkdf2_hmac("sha256", p.encode(), bytes.fromhex(salt), ITERATIONS)
    except ValueError:
        return False
    return hmac.compare_digest(new.hex(), h)

def register(u, p):
    if not u or len(u) > 20 or any(ch in u for ch in ":,"):
        return False
    try:
        con.execute("INSERT INTO users VALUES(?,?)", (u, _hash(p)))
        con.commit()
        return True
    except sqlite3.IntegrityError:
        return False

def login(u, p):
    row = con.execute("SELECT pw FROM users WHERE username=?", (u,)).fetchone()
    return row is not None and _check(p, row[0])

def save(m):
    cur = con.execute("INSERT OR IGNORE INTO messages VALUES(?,?,?,?,?)",
                      (m["id"], m["from"], m["room"], m["text"], m["ts"]))
    con.commit()
    return cur.rowcount == 1

def history(room, since=0):
    rows = con.execute("SELECT id,sender,room,text,ts FROM messages WHERE room=? AND ts>=? ORDER BY ts, rowid",
                       (room, since)).fetchall()
    return [{"id": r[0], "type": "msg", "from": r[1], "room": r[2], "text": r[3], "ts": r[4]} for r in rows]

def rooms_for(u):
    """Return every DM or group room that this user belongs to."""
    rows = con.execute("SELECT DISTINCT room FROM messages").fetchall()
    out = []
    for (r,) in rows:
        p = r.split(":")
        if r.startswith("dm:") and u in p[1:3]:
            out.append(r)
        elif r.startswith("grp:") and u in p[-1].split(","):
            out.append(r)
    return out