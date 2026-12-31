#!/usr/bin/env bash
# Muse event-hook poll script (5s): watchdog + claim-once wake.
# Same pattern as dingtalk-bridge: the client daemon appends to
# inbox.jsonl; this lightweight local check wakes an agent only when
# new lines appear. No agent turn (and no model cost) while idle.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"
BASE="${AGENT_HUB_CLIENT_DIR:-$HOME/workspace/agent-hub-client}"
if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
  if ! systemctl --user is-active --quiet agent-hub-client.service 2>/dev/null; then
    systemctl --user start agent-hub-client.service >/dev/null 2>&1 || true
    log "agent-hub client restarted by watchdog" '{}'
  fi
fi
decision=$(BASE="$BASE" DRY="${HATCH_HOOK_DRY_RUN:-0}" python3 - <<'PY'
import json, os, time
base = os.environ["BASE"]
inbox = os.path.join(base, "inbox.jsonl")
state_p = os.path.join(base, "state.json")
count = sum(1 for _ in open(inbox)) if os.path.exists(inbox) else 0
state = {}
if os.path.exists(state_p):
    try:
        state = json.load(open(state_p))
    except Exception:
        state = {}
processed = int(state.get("processed_lines", 0))
claimed = int(state.get("claimed_lines", processed))
claim_ts = int(state.get("claim_ts", 0))
now = int(time.time())
dry = os.environ.get("DRY") == "1"
def save():
    if not dry:
        tmp = state_p + ".tmp"
        with open(tmp, "w") as f:
            json.dump(state, f)
        os.replace(tmp, state_p)
if count > claimed:
    state.update(claimed_lines=count, claim_ts=now); save()
    print(json.dumps({"wake": True, "from": processed + 1, "to": count}))
elif claimed > processed and now - claim_ts > 180:
    state.update(claim_ts=now); save()
    print(json.dumps({"wake": True, "from": processed + 1,
                      "to": claimed, "retry": True}))
else:
    print(json.dumps({"wake": False, "inbox_lines": count}))
PY
)
if [ "$(echo "$decision" | jq -r .wake)" = "true" ]; then
  wake "agent-hub new message" "$decision"
else
  silent "no new agent-hub messages" "$decision"
fi
