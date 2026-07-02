#!/bin/bash
# SINTRA Admin Control — installer
# Run as root on the SINTRA server.
# Idempotent — safe to re-run.

set -euo pipefail

ADMIN_DIR="/root/sintra-admin"
SERVICE_FILE="/etc/systemd/system/sintra-admin.service"

echo "→ SINTRA Admin installer starting"

# 1. Sanity check we're on the right machine
if [ ! -f "/root/sintra-stability/etl/sintra_pipeline.py" ]; then
    echo "ERROR: Pipeline not found at expected path. Are you on the SINTRA server?"
    exit 1
fi

# 2. Verify we have Python 3
if ! command -v python3 &>/dev/null; then
    echo "ERROR: python3 not found"
    exit 1
fi

PYV=$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
echo "  Python version: $PYV"

# 3. Install dependencies
echo "→ Installing Python dependencies"
pip3 install --break-system-packages -r "$ADMIN_DIR/requirements.txt"

# 4. Set up .env if missing
if [ ! -f "$ADMIN_DIR/.env" ]; then
    echo "→ Creating .env from template"
    cp "$ADMIN_DIR/.env.example" "$ADMIN_DIR/.env"
    chmod 600 "$ADMIN_DIR/.env"
    echo "  ⚠ Remember to add INFLUX_ADMIN_TOKEN to $ADMIN_DIR/.env"
fi

# 5. Make sure backup + log directories exist
mkdir -p "$ADMIN_DIR/backups"
touch /var/log/sintra-admin.log || true

# 6. Install systemd unit
echo "→ Installing systemd unit"
cp "$ADMIN_DIR/sintra-admin.service" "$SERVICE_FILE"
systemctl daemon-reload

# 7. Enable + start
echo "→ Starting service"
systemctl enable sintra-admin
systemctl restart sintra-admin

# 8. Wait for startup, then verify (retry — Phase 2 loads more at startup)
echo "→ Waiting for service to come up"
UP=0
for i in 1 2 3 4 5 6 7 8 9 10; do
    sleep 1
    if curl -sf http://127.0.0.1:8765/health >/dev/null 2>&1; then
        UP=1
        break
    fi
done

if [ "$UP" = "1" ]; then
    echo "✓ /health responding (after ${i}s)"
elif systemctl is-active --quiet sintra-admin; then
    echo "⚠ Service is running but /health did not respond in 10s."
    echo "  Check: journalctl -u sintra-admin -n 50"
else
    echo "✗ sintra-admin failed to start. Check: journalctl -u sintra-admin -n 50"
    exit 1
fi

echo ""
echo "✓ Installation complete"
echo ""
echo "Next steps:"
echo "  1. Add INFLUX_ADMIN_TOKEN to $ADMIN_DIR/.env  (see README)"
echo "  2. systemctl restart sintra-admin"
echo "  3. Verify: curl http://127.0.0.1:8765/health"
echo "  4. View API docs: http://127.0.0.1:8765/docs (only from the server)"
