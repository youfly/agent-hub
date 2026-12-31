#!/usr/bin/env python3
"""Manage config/identities.json without hand-editing.

  python3 hub-id.py --from ai-agent rn --to muse
  python3 hub-id.py --from rn --to muse ai-agent
  python3 hub-id.py --from rn muse --to muse rn   # both directions
  python3 hub-id.py --list                        # list identities
  python3 hub-id.py --rotate rn                   # new token for rn
  python3 hub-id.py                               # this help

--from names may send to --to names. Direction is explicit: for
two-way traffic put both names on both sides. New identities get a
fresh token printed once (save it on that host); existing identities
and tokens are untouched. The hub hot-reloads the file, no restart.
"""
import hashlib
import json
import os
import secrets
import sys

PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                    "config", "identities.json")
if not os.path.isdir(os.path.dirname(PATH)):
    PATH = "identities.json"          # run next to the file instead

cfg = {"identities": {}}
if os.path.exists(PATH):
    text = open(PATH).read().strip()
    if text:
        try:
            cfg = json.loads(text)
        except json.JSONDecodeError:
            sys.exit(f"{PATH} is not valid JSON; fix or delete it")
ids = cfg["identities"]

if len(sys.argv) < 2 or sys.argv[1] in ("--help", "-h"):
    print(__doc__)
    sys.exit(0)
if sys.argv[1] == "--list":
    print("identities:", ", ".join(sorted(ids)) or "(none)")
    for name in sorted(ids):
        print(f"  {name} -> {', '.join(ids[name]['can_send_to']) or '-'}")
    sys.exit(0)

if sys.argv[1] == "--rotate":
    for name in sys.argv[2:]:
        token = secrets.token_urlsafe(32)
        entry = ids.setdefault(name, {"can_send_to": []})
        entry["token_sha256"] = hashlib.sha256(token.encode()).hexdigest()
        print(f"{name}\t{token}   <- new token, save it on {name}")
    os.makedirs(os.path.dirname(PATH) or ".", exist_ok=True)
    with open(PATH, "w") as f:
        json.dump(cfg, f, indent=2)
    print(f"wrote {PATH}: {', '.join(sorted(ids))}")
    sys.exit(0)

senders, receivers, current = [], [], None
for arg in sys.argv[1:]:
    if arg == "--from":
        current = senders
    elif arg == "--to":
        current = receivers
    elif current is None:
        sys.exit("usage: hub-id.py --from <senders...> --to <receivers...>")
    else:
        current.append(arg)
if not senders or not receivers:
    sys.exit("usage: hub-id.py --from <senders...> --to <receivers...>")


def ensure(name):
    if name not in ids:
        token = secrets.token_urlsafe(32)
        ids[name] = {
            "token_sha256": hashlib.sha256(token.encode()).hexdigest(),
            "can_send_to": [],
        }
        print(f"{name}\t{token}   <- new token, save it on {name}")


for name in senders + receivers:
    ensure(name)
for sender in senders:
    for receiver in receivers:
        if sender != receiver and receiver not in ids[sender]["can_send_to"]:
            ids[sender]["can_send_to"].append(receiver)

os.makedirs(os.path.dirname(PATH) or ".", exist_ok=True)
with open(PATH, "w") as f:
    json.dump(cfg, f, indent=2)
print(f"wrote {PATH}: {', '.join(sorted(ids))}")
