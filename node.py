"""One node of the cluster: causal chat, a replicated key-value store and a bank with snapshots.

All state is in memory and guarded by one lock. Nodes talk over HTTP: every peer has its own outgoing queue
and sender thread, so a link is reliable, in order (FIFO) and delivers each message exactly once.
"""
import json
import os
import threading
import urllib.request
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

NODE_ID = os.environ["NODE_ID"]                                             # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",") if p}   # e.g. {"node-b": "node-b:8000"}
SEND_TIMEOUT = 1        # seconds; connections to a cut node hang instead of failing
RETRY_PAUSE = 0.2       # seconds between attempts
BATCH = 200             # messages per request, so that a long queue drains quickly

lock = threading.RLock()        # guards all state below


# ---------- vector clock helpers ----------

def vc_merge(x, y):
    """Maximum of every counter."""
    return {n: max(x.get(n, 0), y.get(n, 0)) for n in x.keys() | y.keys()}


def vc_le(x, y):
    """x is before y, or equal to it. A missing counter is 0."""
    return all(count <= y.get(n, 0) for n, count in x.items())


# ---------- links between nodes ----------

class Link:
    """Outgoing queue to one peer. A message leaves the queue only after the peer has confirmed it."""

    def __init__(self, address):
        self.url = f"http://{address}/internal"
        self.queue = deque()                    # (seq, message)
        self.next_seq = 1
        self.changed = threading.Condition(lock)

    def send(self, message):
        """Only adds to the queue, never blocks on the network. Call with the lock held."""
        self.queue.append((self.next_seq, message))
        self.next_seq += 1
        self.changed.notify()

    def run(self):
        while True:
            with lock:
                while not self.queue:
                    self.changed.wait()
                batch = [self.queue[i] for i in range(min(BATCH, len(self.queue)))]
            if self.post(batch):
                with lock:
                    for _ in batch:
                        self.queue.popleft()
            else:
                threading.Event().wait(RETRY_PAUSE)

    def post(self, batch):
        data = json.dumps({"from": NODE_ID, "batch": batch}).encode()
        request = urllib.request.Request(self.url, data, {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=SEND_TIMEOUT) as r:
                return r.status == 200
        except Exception:                       # cut off, not started yet, answer lost: send the same batch again
            return False


links = {name: Link(address) for name, address in PEERS.items()}
last_seq = {name: 0 for name in PEERS}          # last message number processed from every peer


def broadcast(message):
    for link in links.values():
        link.send(message)


def receive(sender, batch):
    """A batch from a peer. If our answer got lost, the batch comes again: skip what we already have."""
    with lock:
        for seq, message in batch:
            if seq > last_seq[sender]:
                HANDLERS[message["type"]](sender, message)
                last_seq[sender] = seq


# ---------- Parts 1-3: chat ----------

log = []                # shown messages: {"text", "from", "lamport", "vc"}
log_count = {}          # how many messages from each node are in the log
waiting = []            # messages that arrived before something they depend on
lamport = 0
vc = {}


def show(entry):
    log.append(entry)
    log_count[entry["from"]] = log_count.get(entry["from"], 0) + 1


def say(text):
    global lamport, vc
    with lock:
        seen = dict(log_count)                  # what the sender had in its log before this message
        lamport += 1
        vc = {**vc, NODE_ID: vc.get(NODE_ID, 0) + 1}
        entry = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": vc}
        show(entry)
        broadcast({"type": "chat", "entry": entry, "seen": seen})
        return entry


def on_chat(sender, message):
    """Show every waiting message whose dependencies are in the log. Each shown one may unblock others."""
    global lamport, vc
    waiting.append(message)
    while ready := next((m for m in waiting if vc_le(m["seen"], log_count)), None):
        waiting.remove(ready)
        entry = ready["entry"]
        lamport = max(lamport, entry["lamport"]) + 1
        vc = vc_merge(vc, entry["vc"])
        vc[NODE_ID] = vc.get(NODE_ID, 0) + 1
        show(entry)


# ---------- Parts 4-5: replicated store ----------

store = {}              # key -> versions {"value", "vc"}; more than one version means a conflict
used_counter = {}       # key -> the last counter this node gave to its own write


def keep(key, new):
    """Add a version unless we have it or a later one. Remove the versions that it replaces."""
    versions = store.get(key, [])
    if not any(vc_le(new["vc"], old["vc"]) for old in versions):
        store[key] = [old for old in versions if not vc_le(old["vc"], new["vc"])] + [new]


def put(key, value, context):
    with lock:
        counter = max(context.get(NODE_ID, 0), used_counter.get(key, 0)) + 1
        used_counter[key] = counter
        version = {"value": value, "vc": {**context, NODE_ID: counter}}
        keep(key, version)
        broadcast({"type": "kv", "key": key, "version": version})
        return version


def on_kv(sender, message):
    keep(message["key"], message["version"])


# ---------- Part 6: bank account and Chandy-Lamport snapshot ----------
# Money and markers use the same FIFO links, so a marker separates the money sent before it from the money after it.

balance = 1000
snapshots = {}          # id -> {"balance", "in_flight": {peer: [amounts]}, "open": peers whose marker is missing}


def transfer(to, amount):
    global balance
    if to not in links or type(amount) is not int or amount <= 0:
        raise ValueError("need another node and a positive whole amount")
    with lock:
        if amount > balance:
            return 409, {"error": "not enough money"}
        balance -= amount
        links[to].send({"type": "money", "amount": amount})
        return 200, {"balance": balance}


def on_money(sender, message):
    global balance
    balance += message["amount"]
    for snapshot in snapshots.values():
        if sender in snapshot["open"]:          # sent before the sender's marker: it was in flight
            snapshot["in_flight"][sender].append(message["amount"])


def record(snapshot_id):
    """Record our own state, then send markers before anything else can be sent."""
    snapshots[snapshot_id] = {"balance": balance, "in_flight": {n: [] for n in links}, "open": set(links)}
    broadcast({"type": "marker", "id": snapshot_id})


def start_snapshot():
    snapshot_id = uuid.uuid4().hex
    with lock:
        record(snapshot_id)
    return snapshot_id


def on_marker(sender, message):
    if message["id"] not in snapshots:
        record(message["id"])
    snapshots[message["id"]]["open"].discard(sender)


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
        if not isinstance(body, dict):
            raise ValueError("the body must be a JSON object")
        return body

    def handle_request(self):
        """Every route returns (status, JSON body)."""
        name, _, arg = urlsplit(self.path).path.lstrip("/").partition("/")
        route = getattr(self, f"{self.command}_{name}", None)
        if route is None:
            return self.reply(404, {"error": "not found"})
        try:
            status, answer = route(unquote(arg))
        except (AttributeError, KeyError, TypeError, ValueError) as e:
            status, answer = 400, {"error": f"bad request: {e!r}"}
        self.reply(status, answer)

    do_GET = do_POST = do_PUT = handle_request

    def GET_health(self, _):
        return 200, {"node": NODE_ID}

    def POST_internal(self, _):
        body = self.body()
        receive(body["from"], body["batch"])
        return 200, {}

    def POST_say(self, _):
        return 200, say(self.body()["text"])

    def GET_log(self, _):
        with lock:
            return 200, {"messages": list(log)}

    def GET_kv(self, key):
        with lock:
            return 200, {"versions": list(store.get(key, []))}

    def PUT_kv(self, key):
        body = self.body()
        context = body.get("context") or {}
        if not all(type(count) is int and count >= 0 for count in context.values()):
            raise ValueError("context must be a vector clock")
        return 200, put(key, body["value"], context)

    def GET_balance(self, _):
        with lock:
            return 200, {"balance": balance}

    def POST_transfer(self, _):
        body = self.body()
        return transfer(body["to"], body["amount"])

    def POST_snapshot(self, _):
        return 200, {"id": start_snapshot()}

    def GET_snapshot(self, snapshot_id):
        with lock:
            s = snapshots.get(snapshot_id)
            if s is None:
                return 404, {"error": "unknown snapshot"}
            return 200, {"done": not s["open"], "balance": s["balance"],
                         "in_flight": {n: list(amounts) for n, amounts in s["in_flight"].items()}}

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


if __name__ == "__main__":
    for link in links.values():
        threading.Thread(target=link.run, daemon=True).start()
    Server(("0.0.0.0", 8000), Handler).serve_forever()
