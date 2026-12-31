#!/bin/sh
# Start as root only to fix the data volume ownership, then drop to app.
mkdir -p /data
chown app:app /data 2>/dev/null || true
exec su-exec app python3 /app/hub.py
