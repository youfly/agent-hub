#!/usr/bin/env python3
"""Send one message through agent-hub. Scripts can equally use curl.

  send.py --hub https://hub.example.com --token-file ~/.agent-hub/token \
          --to muse --type adb_down --payload '{"host":"ai-agent"}'
"""
import argparse
import json
import sys
import urllib.request

ap = argparse.ArgumentParser()
ap.add_argument("--hub", required=True)
ap.add_argument("--token-file", required=True)
ap.add_argument("--to", required=True)
ap.add_argument("--type", default="notify")
ap.add_argument("--payload", default="null", help="JSON value")
ap.add_argument("--id", help="optional dedup id; resending same id is a no-op")
ap.add_argument("--ttl-secs", type=int)
ap.add_argument("--wait", type=int, metavar="SECS",
                help="wait-for-reply mode: poll for the receiver's reply "
                     "up to SECS, print it, exit 2 on timeout")
args = ap.parse_args()

body = {"to": args.to, "type": args.type, "payload": json.loads(args.payload)}
if args.wait:
    body["reply_expected"] = True
if args.id:
    body["id"] = args.id
if args.ttl_secs:
    body["ttl_secs"] = args.ttl_secs
req = urllib.request.Request(
    args.hub.rstrip("/") + "/send", data=json.dumps(body).encode(),
    headers={"Authorization": "Bearer " + open(args.token_file).read().strip(),
                 "User-Agent": "agent-hub/0.2",
             "Content-Type": "application/json"}, method="POST")
token = open(args.token_file).read().strip()
try:
    with urllib.request.urlopen(req, timeout=15) as r:
        result = json.loads(r.read())
    print(json.dumps(result, ensure_ascii=False))
except urllib.error.HTTPError as e:
    print(e.read().decode(), file=sys.stderr)
    sys.exit(1)

if args.wait:
    import time
    deadline = time.time() + args.wait
    while time.time() < deadline:
        poll = max(1, min(25, int(deadline - time.time())))
        wait_req = urllib.request.Request(
            f"{args.hub.rstrip('/')}/wait?id={result['id']}&timeout={poll}",
            headers={"Authorization": f"Bearer {token}",
                           "User-Agent": "agent-hub/0.2"})
        with urllib.request.urlopen(wait_req, timeout=35) as r:
            reply = json.loads(r.read())
        if reply.get("replied"):
            print(json.dumps(reply, ensure_ascii=False))
            sys.exit(0)
    print("no reply before timeout", file=sys.stderr)
    sys.exit(2)
