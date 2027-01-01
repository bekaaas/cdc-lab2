import json
import os
import time
from collections import Counter
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Queue
from threading import Lock, Thread
from uuid import uuid4

NODE = os.environ["NODE_ID"]
peers = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",") if p}
outbox = {name: Queue() for name in peers}
lock = Lock()
received = set()
messages = []
lamport = 0
clock = Counter()
seen = Counter()
pending = []
store = {}
writes = Counter()
balance = 1000
snapshots = {}


def send(kind, data, target=None):
    packet = json.dumps({"id": uuid4().hex, "source": NODE, "kind": kind, "data": data})
    for name, queue in outbox.items():
        if target is None or name == target:
            queue.put(packet)


def worker(name):
    # One FIFO per peer. Retry the same packet until it is acknowledged.
    while True:
        packet = outbox[name].get()
        while True:
            conn = HTTPConnection(peers[name], timeout=0.8)
            try:
                conn.request("POST", "/receive", packet, {"Content-Type": "application/json"})
                response = conn.getresponse()
                response.read()
                if response.status == 200:
                    break
            except (OSError, HTTPException):
                pass
            finally:
                conn.close()
            time.sleep(0.1)
        outbox[name].task_done()


def say(text):
    global lamport
    lamport += 1
    clock[NODE] += 1
    message = {"from": NODE, "text": text, "lamport": lamport, "vc": dict(clock)}
    messages.append(message)
    send("chat", {"message": message, "seen": dict(seen)})
    seen[NODE] += 1


def deliver(message):
    global lamport, clock
    lamport = max(lamport, message["lamport"]) + 1
    clock |= Counter(message["vc"])
    clock[NODE] += 1
    messages.append(message)
    seen[message["from"]] += 1


def drain():
    # Delivery can unlock an earlier arrival, so restart after each match.
    while pending:
        for i, item in enumerate(pending):
            if all(seen[n] >= count for n, count in item["seen"].items()):
                deliver(pending.pop(i)["message"])
                break
        else:
            return


def covered(x, y):
    return all(count <= y.get(n, 0) for n, count in x.items())


def merge(key, version):
    versions = store.get(key, [])
    vc = version["vc"]
    if any(covered(vc, old["vc"]) for old in versions):
        return
    store[key] = [old for old in versions if not covered(old["vc"], vc)] + [version]
    writes[key] = max(writes[key], vc.get(NODE, 0))


def put(key, value, context):
    # Only the client knows which versions this write supersedes.
    vc = dict(context)
    vc[NODE] = max(writes[key], vc.get(NODE, 0)) + 1
    version = {"value": value, "vc": vc}
    merge(key, version)
    send("write", {"key": key, "version": version})


def marker(sid, source=None):
    if sid not in snapshots:
        snapshots[sid] = {
            "balance": balance,
            "in_flight": {name: [] for name in peers},
            "open": set(peers),
        }
        send("marker", sid)
    snapshots[sid]["open"].discard(source)


def credit(source, amount):
    global balance
    balance += amount
    for state in snapshots.values():
        if source in state["open"]:
            state["in_flight"][source].append(amount)


def receive(packet):
    if packet["id"] in received:
        return
    data = packet["data"]
    if packet["kind"] == "chat":
        pending.append(data)
        drain()
    elif packet["kind"] == "write":
        merge(data["key"], data["version"])
    elif packet["kind"] == "marker":
        marker(data, packet["source"])
    elif packet["kind"] == "transfer":
        credit(packet["source"], data)
    received.add(packet["id"])


def route(method, path, body):
    global balance
    if path.startswith("/kv/"):
        key = path[4:]
        if method == "PUT":
            put(key, body["value"], body.get("context", {}))
            return 200, {}
        if method == "GET":
            return 200, {"versions": store.get(key, [])}
    if method == "GET":
        if path == "/balance":
            return 200, {"balance": balance}
        if path.startswith("/snapshot/"):
            state = snapshots.get(path.split("/", 2)[2])
            if state is None:
                return 404, {}
            return 200, {"done": not state["open"], "balance": state["balance"],
                         "in_flight": state["in_flight"]}
        if path == "/health":
            return 200, {"node": NODE}
        if path == "/log":
            return 200, {"messages": messages}
    elif method == "POST":
        if path == "/snapshot":
            sid = uuid4().hex
            marker(sid)
            return 200, {"id": sid}
        if path == "/transfer":
            target, amount = body["to"], body["amount"]
            if target not in peers or type(amount) is not int or not 0 < amount <= balance:
                return 400, {"error": "invalid transfer"}
            balance -= amount
            send("transfer", amount, target)
            return 200, {}
        if path == "/say":
            say(body["text"])
            return 200, {}
        if path == "/receive" and body["source"] in peers:
            receive(body)
            return 200, {}
    return 404, {}


class Handler(BaseHTTPRequestHandler):
    def handle_request(self):
        try:
            size = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(size) or b"{}")
            with lock:
                status, result = route(self.command, self.path, body)
                payload = json.dumps(result).encode()
        except (KeyError, ValueError, TypeError):
            status, payload = 400, b'{"error":"bad request"}'
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = do_PUT = handle_request

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for peer in peers:
        Thread(target=worker, args=(peer,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
