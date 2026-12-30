"""In-memory replica. Only the per-peer workers perform network I/O to peers."""
import json
import os
import time
from collections import Counter
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Queue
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


def deliver(packet):
    source, seq = packet["source"], packet["seq"]
    if source not in peers or seq > received[source] + 1:
        return 409, {}
    if seq <= received[source]:
        return 200, {}
    if packet["kind"] == "chat":
        receive_chat(packet)
    else:
        return 400, {}
    received[source] = seq
    return 200, {}


def route(method, path, body):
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
