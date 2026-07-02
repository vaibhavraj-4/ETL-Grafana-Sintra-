# SINTRA Admin Control API

Lightweight operational control module for the SINTRA pipeline. Provides a backend API that the Grafana Admin Dashboard calls to trigger ETL runs, change scheduling, and update configuration parameters safely.

## Architecture

```
Grafana Admin Dashboard  (UI only — no business logic)
        ↓
FastAPI Control Service (this repo, localhost:8765)
        ↓
config.yaml  /  crontab  /  sintra_pipeline.py
        ↓
sintra_admin InfluxDB bucket  (audit log + run status)
        ↓
Read back into Grafana
```

## Install (one-time, on the SINTRA server)

```bash
# 1. Clone or copy this directory to /root/sintra-admin
cd /root/sintra-admin

# 2. Install Python dependencies
pip3 install --break-system-packages -r requirements.txt

# 3. Configure environment
cp .env.example .env
# Edit .env to add INFLUX_ADMIN_TOKEN (see "Create InfluxDB token" below)

# 4. Install systemd unit
cp sintra-admin.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now sintra-admin

# 5. Verify
curl http://127.0.0.1:8765/health
```

## Create InfluxDB token

The admin module writes audit logs and run status to a separate `sintra_admin` bucket. Create it once:

```bash
# Create the bucket
influx bucket create --name sintra_admin --org sintra --retention 90d

# Get the bucket ID
BUCKET_ID=$(influx bucket list --org sintra --name sintra_admin --hide-headers | awk '{print $1}')

# Create a write-only token for it
influx auth create \
  --org sintra \
  --write-bucket "$BUCKET_ID" \
  --description "sintra-admin write token"

# Copy the token (starts with a long string) into .env as INFLUX_ADMIN_TOKEN
```

## Operations

| Task | Command |
|---|---|
| Check status | `systemctl status sintra-admin` |
| View logs | `journalctl -u sintra-admin -f` |
| Restart | `systemctl restart sintra-admin` |
| Stop | `systemctl stop sintra-admin` |
| Test endpoint | `curl http://127.0.0.1:8765/health` |

## Security model

- The API listens on `127.0.0.1:8765` only — never exposed to the public internet.
- All requests must come from localhost (Grafana on the same host).
- Auth is via Grafana's `auth_proxy` — Grafana validates the user, forwards `X-WEBAUTH-USER` header to the API.
- The API records every state-changing action to the `admin_audit` measurement with the real Grafana username.
- All config file writes are preceded by a timestamped `.bak` copy; last 10 retained.
- **Secret redaction:** `GET /config` masks any field whose name contains `token`, `password`, `secret`, `passwd`, `api_key`, or `apikey`. Operators see config structure and non-sensitive values, never the actual credentials. The editable-parameters endpoint (`GET /config/editable`) only ever exposes the 8 safe tuning parameters — secrets are not editable through this API at all.

## Endpoints (so far)

- `GET /health` — liveness check, no auth required
- `GET /health/full` — deeper check + sanity validation, requires auth
- `GET /docs` — interactive OpenAPI documentation

More endpoints added in subsequent phases.
