#!/usr/bin/env python3
"""agent-hub: identity-based message relay with a persistent queue.

Every host/script authenticates with a per-identity token and may only
send to identities listed in its can_send_to. Receivers either keep one
long-lived SSE connection (GET /stream) or long-poll GET /inbox; senders
POST /send. Messages stay in SQLite until the receiver POSTs /ack, so
offline receivers get them on reconnect and unacked messages are
redelivered (at-least-once; receivers dedup by message id).

Wait-for-reply mode: a sender sets reply_expected, then long-polls
GET /wait?id=...; the receiver answers with POST /reply. The hub only
lets the original receiver reply and only the original sender read it.

Stdlib only. Config (identities.json) is hot-reloaded on change.
"""
import hashlib
import hmac
import json
import os
import re
import sqlite3
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

VERSION = "0.2.0"
CONFIG_PATH = os.environ.get("HUB_CONFIG", "/app/identities.json")
DB_PATH = os.environ.get("HUB_DB", "/data/hub.db")
HOST = os.environ.get("HUB_HOST", "0.0.0.0")
PORT = int(os.environ.get("HUB_PORT", "8787"))
MAX_PAYLOAD = 64 * 1024
REDELIVER_SECS = 60          # resend unacked msg to a connected receiver
# Deploy-time choices (compose .env):
#   HUB_PERSIST=0          queue in memory only; hub restart drops it
#                          (no stale messages, but offline queue is lost)
#   HUB_DEFAULT_TTL_SECS   message validity when sender sets no ttl_secs
#   HUB_MAX_TTL_SECS       cap; senders cannot keep messages longer
PERSIST = os.environ.get("HUB_PERSIST", "1") != "0"
DEFAULT_TTL = int(os.environ.get("HUB_DEFAULT_TTL_SECS", "900"))
MAX_TTL = int(os.environ.get("HUB_MAX_TTL_SECS", str(24 * 3600)))
AUDIT_KEEP = 30 * 24 * 3600
RATE_PER_MIN = int(os.environ.get("HUB_RATE_PER_MIN", "120"))
QUEUE_CAP = int(os.environ.get("HUB_QUEUE_CAP", "1000"))
TYPE_RE = re.compile(r"^[a-zA-Z0-9_.-]{1,64}$")

_config_mtime = 0
IDENTITIES = {}


def load_config():
    """Reload identities.json when it changes, so adding a host/script
    identity does not drop existing long connections."""
    global _config_mtime, IDENTITIES
    try:
        mtime = os.path.getmtime(CONFIG_PATH)
        if mtime != _config_mtime:
            with open(CONFIG_PATH) as f:
                IDENTITIES = json.load(f)["identities"]
            _config_mtime = mtime
            print(f"config loaded: {sorted(IDENTITIES)}", flush=True)
    except Exception as e:
        print(f"config reload failed, keeping old: {e}", flush=True)


load_config()

cond = threading.Condition()
online = {}                  # identity -> connection id (single active)
buckets = {}                 # identity -> [tokens, last_refill]
db_lock = threading.Lock()
if PERSIST:
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
db = sqlite3.connect(DB_PATH if PERSIST else ":memory:",
                     check_same_thread=False)
db.row_factory = sqlite3.Row
with db_lock:
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA busy_timeout=5000")
    db.execute("""CREATE TABLE IF NOT EXISTS msgs(
        id TEXT PRIMARY KEY, sender TEXT, target TEXT, type TEXT,
        payload TEXT, created REAL, expires REAL, last_delivered REAL,
        reply_expected INTEGER DEFAULT 0)""")
    cols = [r[1] for r in db.execute("PRAGMA table_info(msgs)")]
    if "reply_expected" not in cols:
        db.execute("ALTER TABLE msgs ADD COLUMN reply_expected INTEGER DEFAULT 0")
    if "supersede_key" not in cols:
        db.execute("ALTER TABLE msgs ADD COLUMN supersede_key TEXT")
    db.execute("""CREATE TABLE IF NOT EXISTS replies(
        msg_id TEXT PRIMARY KEY, replier TEXT, body TEXT,
        created REAL, expires REAL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS audit(
        msg_id TEXT PRIMARY KEY, sender TEXT, target TEXT, type TEXT,
        created REAL, acked_at REAL, replied_at REAL, state TEXT)""")
    db.commit()


def authenticate(handler):
    load_config()
    auth = handler.headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        return None
    digest = hashlib.sha256(auth[7:].strip().encode()).hexdigest()
    for name, cfg in IDENTITIES.items():
        if hmac.compare_digest(digest, cfg.get("token_sha256", "")):
            return name
    return None


def can_send(sender, target):
    return target in IDENTITIES.get(sender, {}).get("can_send_to", [])


def rate_ok(identity):
    now = time.time()
    with cond:
        tokens, last = buckets.get(identity, [RATE_PER_MIN, now])
        tokens = min(RATE_PER_MIN, tokens + (now - last) * RATE_PER_MIN / 60)
        if tokens < 1:
            buckets[identity] = [tokens, now]
            return False
        buckets[identity] = [tokens - 1, now]
        return True


def cleanup(now):
    """Caller holds db_lock. Returns number of rows removed."""
    expired = db.execute(
        "SELECT id FROM msgs WHERE expires<?", (now,)).fetchall()
    for r in expired:
        db.execute("UPDATE audit SET state='expired' WHERE msg_id=? "
                   "AND state='queued'", (r["id"],))
    removed = len(expired)
    removed += db.execute(
        "DELETE FROM msgs WHERE expires<?", (now,)).rowcount
    removed += db.execute(
        "DELETE FROM replies WHERE expires<?", (now,)).rowcount
    removed += db.execute(
        "DELETE FROM audit WHERE created<?", (now - AUDIT_KEEP,)).rowcount
    return removed


def due_msgs(target, now, limit=50):
    """Caller holds db_lock. Returns unacked, unexpired msgs due for
    (re)delivery and marks them delivered now. Expired rows are left
    for the periodic cleanup; they are never delivered."""
    rows = db.execute(
        """SELECT * FROM msgs WHERE target=? AND expires>? AND
           (last_delivered IS NULL OR last_delivered<?)
           ORDER BY created LIMIT ?""",
        (target, now, now - REDELIVER_SECS, limit)).fetchall()
    for r in rows:
        db.execute("UPDATE msgs SET last_delivered=? WHERE id=?",
                   (now, r["id"]))
    db.commit()
    return rows


# Persisted queue: clean SQLite hourly. In-memory queue: every 5 min.
CLEANUP_SECS = int(os.environ.get(
    "HUB_CLEANUP_SECS", "3600" if PERSIST else "300"))


def cleanup_loop():
    """Periodically delete expired messages/replies and old audit rows
    so the DB cannot grow without bound. This is row deletion, not
    VACUUM; delivery already filters expired rows out, so a slow
    cadence is fine and only writes when something was removed."""
    while True:
        time.sleep(CLEANUP_SECS)
        try:
            with db_lock:
                if cleanup(time.time()):
                    db.commit()
                    if PERSIST:
                        db.execute("PRAGMA wal_checkpoint(PASSIVE)")
                else:
                    db.rollback()
        except Exception as e:
            print(f"cleanup failed: {e}", flush=True)


threading.Thread(target=cleanup_loop, daemon=True).start()


def event_of(r):
    return {"id": r["id"], "from": r["sender"], "type": r["type"],
            "payload": json.loads(r["payload"]), "created": r["created"],
            "reply_expected": bool(r["reply_expected"])}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 90

    def log_message(self, fmt, *args):
        print("%s %s" % (self.address_string(), fmt % args), flush=True)

    def reply(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_json(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_PAYLOAD + 4096:
            raise ValueError("body too large")
        return json.loads(self.rfile.read(length) or b"{}")

    def do_GET(self):
        parsed = urlparse(self.path)
        path, qs = parsed.path, parse_qs(parsed.query)
        if path == "/healthz":
            return self.reply(200, {"ok": True, "version": VERSION,
                                    "persist": PERSIST,
                                    "default_ttl_secs": DEFAULT_TTL})
        me = authenticate(self)
        if not me:
            return self.reply(401, {"error": "bad token"})
        if path == "/status":
            with db_lock:
                rows = db.execute(
                    "SELECT target, COUNT(*) c FROM msgs GROUP BY target"
                ).fetchall()
            queued = {r["target"]: r["c"] for r in rows
                      if r["target"] == me or can_send(me, r["target"])}
            with cond:
                now_online = sorted(online)
            return self.reply(200, {"me": me, "version": VERSION,
                                    "online": now_online, "queued": queued})
        if path == "/history":
            limit = min(int(qs.get("limit", ["50"])[0]), 500)
            with db_lock:
                rows = db.execute(
                    """SELECT * FROM audit WHERE sender=? OR target=?
                       ORDER BY created DESC LIMIT ?""",
                    (me, me, limit)).fetchall()
            return self.reply(200, {"history": [dict(r) for r in rows]})
        if path == "/stream":
            return self.stream(me)
        if path == "/inbox":
            return self.inbox(me, qs)
        if path == "/wait":
            return self.wait_reply(me, qs)
        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        me = authenticate(self)
        if not me:
            return self.reply(401, {"error": "bad token"})
        try:
            body = self.read_json()
        except Exception as e:
            return self.reply(400, {"error": str(e)})
        if self.path == "/send":
            return self.send_msg(me, body)
        if self.path == "/ack":
            now = time.time()
            with db_lock:
                cur = db.execute("DELETE FROM msgs WHERE id=? AND target=?",
                                 (body.get("id", ""), me))
                if cur.rowcount:
                    db.execute(
                        "UPDATE audit SET acked_at=?, state='acked' "
                        "WHERE msg_id=?", (now, body.get("id", "")))
                db.commit()
            return self.reply(200, {"acked": cur.rowcount > 0})
        if self.path == "/reply":
            return self.post_reply(me, body)
        return self.reply(404, {"error": "not found"})

    def send_msg(self, me, body):
        target = body.get("to", "")
        mtype = body.get("type", "notify")
        if target not in IDENTITIES:
            return self.reply(404, {"error": "unknown target"})
        if not can_send(me, target):
            return self.reply(403, {"error": f"{me} may not send to {target}"})
        if not TYPE_RE.match(str(mtype)):
            return self.reply(400, {"error": "bad type"})
        payload = json.dumps(body.get("payload"), ensure_ascii=False)
        if len(payload.encode()) > MAX_PAYLOAD:
            return self.reply(413, {"error": "payload too large"})
        if not rate_ok(me):
            return self.reply(429, {"error": "rate limited"})
        ttl = min(max(int(body.get("ttl_secs") or DEFAULT_TTL), 5), MAX_TTL)
        msg_id = str(body.get("id") or uuid.uuid4())
        supersede = str(body["supersede_key"])[:128] \
            if body.get("supersede_key") else None
        now = time.time()
        with db_lock:
            if supersede:
                # State-style event: only the newest queued one matters.
                old = db.execute(
                    "SELECT id FROM msgs WHERE sender=? AND target=? "
                    "AND supersede_key=?", (me, target, supersede)).fetchall()
                for r in old:
                    db.execute("UPDATE audit SET state='superseded' "
                               "WHERE msg_id=?", (r["id"],))
                db.execute("DELETE FROM msgs WHERE sender=? AND target=? "
                           "AND supersede_key=?", (me, target, supersede))
            queued = db.execute(
                "SELECT COUNT(*) c FROM msgs WHERE target=?",
                (target,)).fetchone()["c"]
            if queued >= QUEUE_CAP:
                return self.reply(429, {"error": "target queue full"})
            cur = db.execute(
                "INSERT OR IGNORE INTO msgs VALUES (?,?,?,?,?,?,?,NULL,?,?)",
                (msg_id, me, target, mtype, payload, now, now + ttl,
                 1 if body.get("reply_expected") else 0, supersede))
            inserted = cur.rowcount > 0
            if inserted:
                db.execute("INSERT OR IGNORE INTO audit VALUES "
                           "(?,?,?,?,?,NULL,NULL,'queued')",
                           (msg_id, me, target, mtype, now))
            db.commit()
        with cond:
            target_online = target in online
            cond.notify_all()
        return self.reply(202, {"id": msg_id, "queued": inserted,
                                "duplicate": not inserted,
                                "target_online": target_online})

    def post_reply(self, me, body):
        msg_id = body.get("id", "")
        now = time.time()
        with db_lock:
            row = db.execute("SELECT * FROM audit WHERE msg_id=?",
                             (msg_id,)).fetchone()
            if not row:
                return self.reply(404, {"error": "unknown message"})
            if row["target"] != me:
                return self.reply(403, {"error": "only the receiver may reply"})
            reply_body = {k: v for k, v in body.items() if k != "id"}
            db.execute("INSERT OR REPLACE INTO replies VALUES (?,?,?,?,?)",
                       (msg_id, me, json.dumps(reply_body, ensure_ascii=False),
                        now, now + MAX_TTL))
            db.execute("UPDATE audit SET replied_at=? WHERE msg_id=?",
                       (now, msg_id))
            db.commit()
        with cond:
            cond.notify_all()
        return self.reply(200, {"replied": True, "id": msg_id})

    def wait_reply(self, me, qs):
        msg_id = qs.get("id", [""])[0]
        timeout = min(max(float(qs.get("timeout", ["25"])[0]), 0), 55)
        with db_lock:
            row = db.execute("SELECT * FROM audit WHERE msg_id=?",
                             (msg_id,)).fetchone()
        if not row:
            return self.reply(404, {"error": "unknown message"})
        if row["sender"] != me:
            return self.reply(403, {"error": "only the sender may wait"})
        deadline = time.time() + timeout
        while True:
            with db_lock:
                r = db.execute("SELECT * FROM replies WHERE msg_id=?",
                               (msg_id,)).fetchone()
            if r:
                return self.reply(200, {"replied": True, "id": msg_id,
                                        "from": r["replier"],
                                        "reply": json.loads(r["body"]),
                                        "replied_at": r["created"]})
            remaining = deadline - time.time()
            if remaining <= 0:
                return self.reply(200, {"replied": False, "id": msg_id})
            with cond:
                cond.wait(timeout=min(remaining, 5))

    def inbox(self, me, qs):
        """Long-poll pull mode for receivers without a long connection."""
        timeout = min(max(float(qs.get("timeout", ["25"])[0]), 0), 55)
        deadline = time.time() + timeout
        while True:
            with db_lock:
                rows = due_msgs(me, time.time())
            if rows:
                return self.reply(200, {"messages": [event_of(r) for r in rows]})
            remaining = deadline - time.time()
            if remaining <= 0:
                return self.reply(200, {"messages": []})
            with cond:
                cond.wait(timeout=min(remaining, 5))

    def stream(self, me):
        conn_id = uuid.uuid4().hex
        with cond:
            online[me] = conn_id      # newest connection replaces older
            cond.notify_all()
        # A fresh connection means earlier deliveries were never acked
        # (possibly written into a dead socket): make them due at once.
        with db_lock:
            db.execute("UPDATE msgs SET last_delivered=NULL WHERE target=?",
                       (me,))
            db.commit()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        print(f"stream connected: {me}", flush=True)
        try:
            self.wfile.write(b": connected\n\n")
            self.wfile.flush()
            while True:
                with cond:
                    if online.get(me) != conn_id:
                        break          # replaced by a newer connection
                with db_lock:
                    rows = due_msgs(me, time.time())
                if not rows:
                    self.wfile.write(b": ping\n\n")
                for r in rows:
                    data = json.dumps(event_of(r), ensure_ascii=False)
                    self.wfile.write(f"event: msg\ndata: {data}\n\n".encode())
                self.wfile.flush()
                with cond:
                    cond.wait(timeout=15)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            with cond:
                if online.get(me) == conn_id:
                    del online[me]
            print(f"stream disconnected: {me}", flush=True)


if __name__ == "__main__":
    print(f"agent-hub {VERSION} listening on {HOST}:{PORT}, identities: "
          f"{sorted(IDENTITIES)}", flush=True)
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
