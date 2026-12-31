#!/usr/bin/env python3
"""Generate identities.json (hashed tokens) and print each token once.

  make-config.py muse:ai-agent ai-agent:muse adb-watch:muse > identities.json

Each argument is identity:comma-separated list of identities it may send
to (empty after colon = receive only). Tokens are printed to stderr once;
save each into that host's token file (chmod 600). The hub only stores
SHA-256 hashes, so identities.json leaking does not leak usable tokens.
"""
import hashlib
import json
import secrets
import sys

identities = {}
for spec in sys.argv[1:]:
    name, _, targets = spec.partition(":")
    token = secrets.token_urlsafe(32)
    identities[name] = {
        "token_sha256": hashlib.sha256(token.encode()).hexdigest(),
        "can_send_to": [t for t in targets.split(",") if t],
    }
    print(f"{name}\t{token}", file=sys.stderr)
json.dump({"identities": identities}, sys.stdout, indent=2)
print()
