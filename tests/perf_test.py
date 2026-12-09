"""
perf_test.py (Person D): performance tests for the report.

Start the server first, then run this from any laptop on the same Wi-Fi:
    python tests/perf_test.py                        # server on this laptop
    python tests/perf_test.py --host 192.168.1.20    # server on another laptop

What it measures:
  1. Latency per protocol: sends N messages one at a time and times how long each
     takes to come back through the server, WebSocket vs HTTP + SSE.
  2. Scalability: K WebSocket clients in one room, one of them sends N messages;
     times how long every client takes to receive every message, for growing K.
     It also counts deliveries, so a lost message shows up as "received x/y".
To compare network conditions, run it near the Wi-Fi router, then again far from it.
Test messages go to rooms named "perf-..." so they never mix with real chats.
"""
import argparse, http.client, json, queue, statistics, threading, time, uuid
from contextlib import ExitStack

from websockets.sync.client import connect


def new_id():
    return uuid.uuid4().hex


def get_token(host, port, name):
    """Register (ignored if the name exists) and log in; returns a login token."""
    def post(path, body):
        c = http.client.HTTPConnection(host, port, timeout=10)
        c.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
        data = json.loads(c.getresponse().read())
        c.close()
        return data
    post("/register", {"u": name, "p": "perf-pass"})
    return post("/login", {"u": name, "p": "perf-pass"})["token"]


def report(name, samples, expected):
    """Print one result line: average, median, 95th percentile and max latency in ms."""
    if not samples:
        print(f"  {name:<12} nothing received (0/{expected})")
        return
    s = sorted(samples)
    p95 = s[round(0.95 * (len(s) - 1))]
    print(f"  {name:<12} avg {statistics.mean(s):6.1f} ms   median {statistics.median(s):6.1f}"
          f"   p95 {p95:6.1f}   max {s[-1]:6.1f}   received {len(s)}/{expected}")


# ---------- Test 1a: WebSocket ----------

def ws_latency(host, port, n):
    """One WebSocket: send a message, wait until the server broadcasts it back to us."""
    room = "perf-ws-" + new_id()[:6]
    times = []
    token = get_token(host, port, "perf-" + new_id()[:8])
    with connect(f"ws://{host}:{port}/chat?room={room}&token={token}") as ws:
        for i in range(n):
            mid = new_id()
            start = time.perf_counter()
            ws.send(json.dumps({"id": mid, "type": "msg", "from": "perf", "text": f"ping {i}"}))
            try:
                while json.loads(ws.recv(timeout=5)).get("id") != mid:
                    pass
                times.append((time.perf_counter() - start) * 1000)
            except TimeoutError:
                pass                                   # lost: shows up as received x/n
    return times


# ---------- Test 1b: HTTP + SSE ----------

class SSEListener(threading.Thread):
    """Keeps GET /sse/stream open and queues (arrival time, message) for every event."""

    def __init__(self, host, port, room, token):
        super().__init__(daemon=True)
        self.conn = http.client.HTTPConnection(host, port, timeout=30)
        self.conn.request("GET", f"/sse/stream?room={room}&token={token}")
        self.response = self.conn.getresponse()       # returns once the server has subscribed us
        self.inbox = queue.Queue()

    def run(self):
        try:
            for line in self.response:                 # the stream arrives one line at a time
                line = line.decode().strip()
                if line.startswith("data:"):
                    m = json.loads(line[5:])
                    if m.get("id"):                    # skip ping events, they carry no message
                        self.inbox.put((time.perf_counter(), m))
        except Exception:
            pass                                       # connection closed at the end of the test

    def close(self):
        self.conn.close()


def sse_latency(host, port, n):
    """POST a message, wait until it arrives on our open SSE stream."""
    room = "perf-sse-" + new_id()[:6]
    token = get_token(host, port, "perf-" + new_id()[:8])
    listener = SSEListener(host, port, room, token)
    listener.start()
    poster = http.client.HTTPConnection(host, port, timeout=10)    # reused for every POST (keep-alive)
    headers = {"Content-Type": "application/json", "Authorization": f"Bearer {token}"}
    times = []
    for i in range(n):
        mid = new_id()
        body = json.dumps({"id": mid, "type": "msg", "room": room, "text": f"ping {i}"})
        start = time.perf_counter()
        poster.request("POST", "/sse/send", body, headers)
        poster.getresponse().read()
        deadline = start + 5
        try:
            while True:
                arrived, m = listener.inbox.get(timeout=max(0.0, deadline - time.perf_counter()))
                if m["id"] == mid:
                    times.append((arrived - start) * 1000)
                    break
        except queue.Empty:
            pass                                       # lost: shows up as received x/n
    poster.close()
    listener.close()
    return times


# ---------- Test 2: scalability ----------

def ws_fanout(host, port, k, n, gap=0.05):
    """k WebSocket clients in one room; client 0 sends n messages; every client must get every one."""
    room = "perf-scale-" + new_id()[:6]
    arrivals = queue.Queue()                           # (arrival time, message id) from all clients
    sent = {}                                          # message id -> time it was sent

    def listen(ws):
        try:
            while True:
                d = json.loads(ws.recv())              # wait for the message FIRST...
                if d.get("id"):                        # skip the {"type":"joined"} frame
                    arrivals.put((time.perf_counter(), d["id"]))   # ...then read the clock
        except Exception:
            pass                                       # socket closed at the end of the test

    with ExitStack() as stack:                         # closes all k sockets when the block ends
        clients = []
        for _ in range(k):
            token = get_token(host, port, "perf-" + new_id()[:8])   # one user per client
            clients.append(stack.enter_context(
                connect(f"ws://{host}:{port}/chat?room={room}&token={token}")))
        for ws in clients:
            threading.Thread(target=listen, args=(ws,), daemon=True).start()

        for i in range(n):
            mid = new_id()
            sent[mid] = time.perf_counter()
            clients[0].send(json.dumps({"id": mid, "type": "msg", "from": "perf", "text": f"msg {i}"}))
            time.sleep(gap)

        deadline = time.perf_counter() + 5             # give the last messages time to arrive
        while arrivals.qsize() < k * n and time.perf_counter() < deadline:
            time.sleep(0.05)

    times = []
    while not arrivals.empty():
        arrived, mid = arrivals.get()
        if mid in sent:
            times.append((arrived - sent[mid]) * 1000)
    return times


def main():
    ap = argparse.ArgumentParser(description="Performance tests for the chat server")
    ap.add_argument("--host", default="127.0.0.1", help="server IP address (default: this laptop)")
    ap.add_argument("--port", type=int, default=3000)
    ap.add_argument("-n", type=int, default=50, help="messages per test (default: 50)")
    ap.add_argument("--clients", default="1,5,10,25,50", help="client counts for test 2 (default: 1,5,10,25,50)")
    args = ap.parse_args()

    print(f"Server {args.host}:{args.port}, {args.n} messages per test\n")
    print("1. Latency per protocol (send -> the message comes back through the server)")
    report("WebSocket", ws_latency(args.host, args.port, args.n), args.n)
    report("HTTP + SSE", sse_latency(args.host, args.port, args.n), args.n)

    print("\n2. Scalability (one sender; every client must receive every message)")
    for k in [int(x) for x in args.clients.split(",")]:
        report(f"{k} clients", ws_fanout(args.host, args.port, k, args.n), k * args.n)


if __name__ == "__main__":
    main()