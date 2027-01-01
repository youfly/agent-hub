#!/usr/bin/env python3
"""agent-hub client: keep a long connection to the hub, receive messages
addressed to this host's identity, append them to inbox.jsonl and ack.

Optional --handler CMD: run CMD with the message JSON on stdin; ack only
if it exits 0 (otherwise the hub redelivers). Without a handler, ack
after the inbox write is fsynced. Duplicate deliveries (same id) are
acked without reprocessing. Stdlib only.
"""
import argparse
import json
import os
import random
import subprocess
import sys
import time
import urllib.request


_opener = None


def http(hub, token, path, body=None, timeout=30):
    req = urllib.request.Request(
        hub.rstrip("/") + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {token}",
                 "User-Agent": "agent-hub/0.2",
                 "Content-Type": "application/json"},
        method="POST" if body is not None else "GET")
    if _opener is not None:
        return _opener.open(req, timeout=timeout)
    return urllib.request.urlopen(req, timeout=timeout)


def setup_resolve(hub):
    """AGENT_HUB_RESOLVE_IP: connect to this IP for the hub host
    (TLS SNI/cert still use the hostname) and bypass proxy env.
    For hosts whose DNS/proxy breaks the hub domain."""
    global _opener
    ip = os.environ.get("AGENT_HUB_RESOLVE_IP")
    if not ip:
        return
    import socket
    from urllib.parse import urlparse
    host = urlparse(hub).hostname
    real = socket.getaddrinfo

    def patched(h, port, *a, **kw):
        if h == host:
            return real(ip, port, *a, **kw)
        return real(h, port, *a, **kw)

    socket.getaddrinfo = patched
    _opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hub", required=True, help="https://hub.example.com")
    ap.add_argument("--token-file",
                    help="or set AGENT_HUB_TOKEN env")
    ap.add_argument("--inbox", required=True, help="path to inbox.jsonl")
    ap.add_argument("--handler", help="command run per message, JSON on stdin")
    ap.add_argument("--handler-timeout", type=int, default=120)
    args = ap.parse_args()
    token = (open(args.token_file).read().strip() if args.token_file
             else os.environ["AGENT_HUB_TOKEN"])
    setup_resolve(args.hub)
    os.makedirs(os.path.dirname(os.path.abspath(args.inbox)), exist_ok=True)
    seen_path = args.inbox + ".seen"
    seen = set()
    if os.path.exists(seen_path):
        seen = {l.strip() for l in open(seen_path) if l.strip()}

    def process(msg):
        if msg["id"] in seen:
            return True
        if args.handler:
            r = subprocess.run(args.handler, shell=True,
                               input=json.dumps(msg, ensure_ascii=False),
                               text=True, timeout=args.handler_timeout)
            if r.returncode != 0:
                print(f"handler failed rc={r.returncode} id={msg['id']}",
                      flush=True)
                return False
        with open(args.inbox, "a") as f:
            f.write(json.dumps(msg, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        seen.add(msg["id"])
        with open(seen_path, "a") as f:
            f.write(msg["id"] + "\n")
        return True

    backoff = 1
    while True:
        try:
            print("connecting to hub...", flush=True)
            resp = http(args.hub, token, "/stream", timeout=60)
            backoff = 1
            print("connected", flush=True)
            for raw in resp:
                line = raw.decode("utf-8", "replace").strip()
                if not line.startswith("data:"):
                    continue
                msg = json.loads(line[5:])
                print(f"recv {msg['type']} from {msg['from']} id={msg['id']}",
                      flush=True)
                if process(msg):
                    http(args.hub, token, "/ack", {"id": msg["id"]}).read()
        except Exception as e:
            print(f"connection lost: {e}; retry in {backoff}s", flush=True)
            time.sleep(backoff + random.uniform(0, 1))
            backoff = min(backoff * 2, 60)


if __name__ == "__main__":
    sys.exit(main())
