#!/usr/bin/env python3
"""Manage config/identities.json without hand-editing.

  python3 hub-id.py ai-agent rn dot   # add hosts (creates file if needed)
  python3 hub-id.py                   # list current identities

Each named host gets a fresh token (printed once, save it on that host)
and can send to muse; muse can send back. Existing identities and their
tokens are left untouched. The hub hot-reloads the file, no restart.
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
    cfg = json.load(open(PATH))
ids = cfg["identities"]

if len(sys.argv) < 2:
    print("identities:", ", ".join(sorted(ids)) or "(none)")
    for name in sorted(ids):
        print(f"  {name} -> {', '.join(ids[name]['can_send_to']) or '-'}")
    print(__doc__)
    sys.exit(0)

def ensure(name):
    if name not in ids:
        token = secrets.token_urlsafe(32)
        ids[name] = {
            "token_sha256": hashlib.sha256(token.encode()).hexdigest(),
            "can_send_to": [],
        }
        print(f"{name}\t{token}   <- new token, save it on {name}")

ensure("muse")
for name in sys.argv[1:]:
    ensure(name)
    if "muse" not in ids[name]["can_send_to"]:
        ids[name]["can_send_to"].append("muse")
    if name not in ids["muse"]["can_send_to"]:
        ids["muse"]["can_send_to"].append(name)

os.makedirs(os.path.dirname(PATH) or ".", exist_ok=True)
with open(PATH, "w") as f:
    json.dump(cfg, f, indent=2)
print(f"wrote {PATH}: {', '.join(sorted(ids))}")
