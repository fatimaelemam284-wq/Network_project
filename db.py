import sqlite3, hashlib

con = sqlite3.connect("chat.db", check_same_thread=False)
con.execute("CREATE TABLE IF NOT EXISTS users(username TEXT PRIMARY KEY, pw TEXT)")
con.execute("CREATE TABLE IF NOT EXISTS messages(id TEXT PRIMARY KEY, sender TEXT, room TEXT, text TEXT, ts INTEGER)")
con.commit()

def register(u, p):
    try:
        con.execute("INSERT INTO users VALUES(?,?)", (u, hashlib.sha256(p.encode()).hexdigest()))
        con.commit()
        return True
    except sqlite3.IntegrityError:
        return False

def login(u, p):
    row = con.execute("SELECT 1 FROM users WHERE username=? AND pw=?",
                      (u, hashlib.sha256(p.encode()).hexdigest())).fetchone()
    return row is not None

def save(m):
    cur = con.execute("INSERT OR IGNORE INTO messages VALUES(?,?,?,?,?)",
                      (m["id"], m["from"], m["room"], m["text"], m["ts"]))
    con.commit()
    return cur.rowcount == 1

def history(room, since=0):
    rows = con.execute("SELECT id,sender,room,text,ts FROM messages WHERE room=? AND ts>=? ORDER BY ts",
                       (room, since)).fetchall()
    return [{"id": r[0], "from": r[1], "room": r[2], "text": r[3], "ts": r[4]} for r in rows]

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

if __name__ == "__main__":
    print(register("ali", "123"), register("ali", "123"))
    m = {"id": "1", "from": "ali", "room": "general", "text": "hi", "ts": 1}
    print(save(m), save(m))
    print(history("general"))
