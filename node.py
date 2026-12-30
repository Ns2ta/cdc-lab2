"""In-memory replica. Only the per-peer workers perform network I/O to peers."""
import json
import os
import time
from collections import Counter
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Queue
from uuid import uuid4
from threading import Lock, Thread

NODE_ID = os.environ["NODE_ID"]
peers = {addr.split(":")[0]: addr for addr in os.environ["PEERS"].split(",") if addr}
outbox = {name: Queue() for name in peers}
received = Counter()
lock = Lock()


def send_loop(peer):
    # One unacknowledged packet per channel. Retries reuse its sequence number.
    seq = 0
    while True:
        packet = outbox[peer].get()
        seq += 1
        data = json.dumps({"source": NODE_ID, "seq": seq, **packet}).encode()
        while True:
            try:
                conn = HTTPConnection(peers[peer], timeout=0.8)
                try:
                    conn.request("POST", "/deliver", data)
                    response = conn.getresponse()
                    response.read()
                    if response.status == 200:
                        break
                finally:
                    conn.close()
            except (OSError, HTTPException):
                pass
            time.sleep(0.1)


def start_workers():
    for peer in peers:
        Thread(target=send_loop, args=(peer,), daemon=True).start()


def broadcast(packet):
    for queue in outbox.values():
        queue.put(packet)


messages = []
lamport = 0
clock = Counter()
seen = Counter()
pending = []


def say(text):
    global lamport
    lamport += 1
    clock[NODE_ID] += 1
    message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": clock.copy()}
    messages.append(message)
    broadcast({"kind": "chat", "message": message, "seen": seen.copy()})
    seen[NODE_ID] += 1


def receive_chat(packet):
    # Only visible messages count as receive events. Each delivery can
    # unblock other senders, including packets that arrived much earlier.
    pending.append(packet)
    while True:
        for item in pending:
            if all(seen[node] >= count for node, count in item["seen"].items()):
                pending.remove(item)
                show(item["message"])
                break
        else:
            return


def show(message):
    global lamport
    seen[message["from"]] += 1
    for node, count in message["vc"].items():
        clock[node] = max(clock[node], count)
    clock[NODE_ID] += 1
    lamport = max(lamport, message["lamport"]) + 1
    messages.append(message)


store = {}
writes = Counter()


def covered(x, y):
    """Every write represented by x is also represented by y."""
    return all(count <= y.get(node, 0) for node, count in x.items())


def merge(key, new):
    current = store.get(key, [])
    if any(covered(new["vc"], v["vc"]) for v in current):
        return
    store[key] = [v for v in current if not covered(v["vc"], new["vc"])] + [new]


def write(key, value, context):
    # Only the client's context establishes dependencies on other writers.
    vc = dict(context)
    writes[key] = max(writes[key], vc.get(NODE_ID, 0)) + 1
    vc[NODE_ID] = writes[key]
    version = {"value": value, "vc": vc}
    merge(key, version)
    broadcast({"kind": "write", "key": key, "version": version})


balance = 1000
snapshots = {}


def record(sid):
    # Markers share the same FIFO queues as transfers. The lock prevents
    # a later transfer from slipping in before a marker is queued.
    snapshots[sid] = {"balance": balance, "open": set(peers),
                      "in_flight": {peer: [] for peer in peers}}
    broadcast({"kind": "marker", "id": sid})


def credit(source, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if source in snapshot["open"]:
            snapshot["in_flight"][source].append(amount)


def deliver(packet):
    source, seq = packet["source"], packet["seq"]
    if source not in peers or seq > received[source] + 1:
        return 409, {}
    if seq <= received[source]:
        return 200, {}
    if packet["kind"] == "chat":
        receive_chat(packet)
    elif packet["kind"] == "transfer":
        credit(source, packet["amount"])
    elif packet["kind"] == "marker":
        sid = packet["id"]
        if sid not in snapshots:
            record(sid)
        snapshots[sid]["open"].discard(source)
    elif packet["kind"] == "write":
        merge(packet["key"], packet["version"])
    else:
        return 400, {}
    received[source] = seq
    return 200, {}


def route(method, path, body):
    global balance
    if method == "POST" and path == "/transfer":
        dest, amount = body["to"], body["amount"]
        if dest not in peers or type(amount) is not int or amount <= 0:
            return 400, {}
        balance -= amount
        outbox[dest].put({"kind": "transfer", "amount": amount})
        return 200, {}
    if method == "POST" and path == "/snapshot":
        sid = uuid4().hex
        record(sid)
        return 200, {"id": sid}
    if method == "GET" and path == "/balance":
        return 200, {"balance": balance}
    if method == "GET" and path.startswith("/snapshot/"):
        snap = snapshots.get(path.split("/")[-1])
        if snap is None:
            return 404, {}
        return 200, {"balance": snap["balance"], "done": not snap["open"],
                     "in_flight": {k: v.copy() for k, v in snap["in_flight"].items()}}
    if path.startswith("/kv/"):
        key = path[4:]
        if method == "GET":
            return 200, {"versions": store.get(key, [])}
        if method == "PUT":
            write(key, body["value"], body.get("context", {}))
            return 200, {}
    if method == "GET":
        if path == "/health":
            return 200, {"node": NODE_ID}
        if path == "/log":
            return 200, {"messages": messages.copy()}
    if method == "POST":
        if path == "/deliver":
            return deliver(body)
        if path == "/say":
            say(body["text"])
            return 200, {}
    return 404, {}


class Handler(BaseHTTPRequestHandler):
    def handle_request(self):
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
            with lock:
                status, answer = route(self.command, self.path, body)
        except (KeyError, ValueError, TypeError):
            status, answer = 400, {}
        data = json.dumps(answer).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = handle_request

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    start_workers()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
