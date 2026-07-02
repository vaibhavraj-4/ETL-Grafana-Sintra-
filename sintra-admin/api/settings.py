"""
SINTRA Admin Control API — settings
All paths and constants in one place. Edit here, nowhere else.
"""

import os
from pathlib import Path

# Load .env BEFORE any os.getenv() calls below. This must happen at import
# time because the env-var reads further down run as soon as this module is
# imported — if .env were loaded later (e.g. in main.py), those reads would
# capture empty values. ADMIN_DIR is hardcoded here so we can find .env
# before ADMIN_DIR itself is defined as a setting.
_ADMIN_DIR = Path("/root/sintra-admin")
try:
    from dotenv import load_dotenv
    _env_file = _ADMIN_DIR / ".env"
    if _env_file.exists():
        load_dotenv(_env_file)
except ImportError:
    pass  # dotenv not installed — env vars must come from the environment

# ---- Paths (production server layout) ----
PIPELINE_DIR = Path("/root/sintra-stability/etl")
PIPELINE_SCRIPT = PIPELINE_DIR / "sintra_pipeline.py"
PIPELINE_CONFIG = PIPELINE_DIR / "config.yaml"
PIPELINE_LOCK = Path("/tmp/sintra.lock")
# Admin-triggered (manual/force) runs use a SEPARATE lock so a long
# force run never blocks the 5-min cron job (which keeps the dashboard
# HEALTHY). Two admin runs still cannot stack: the in-process _run_state
# flag + this lock guard that. A force run and a cron run may overlap
# briefly; writes are idempotent (timestamped points), so that is safe.
ADMIN_RUN_LOCK = Path("/tmp/sintra.lock")
PIPELINE_LOG = Path("/root/sintra-stability/logs/pipeline.log")
PIPELINE_LAST_RUN = PIPELINE_DIR / "last_run.txt"

# Admin module's own files
ADMIN_DIR = Path("/root/sintra-admin")
BACKUP_DIR = ADMIN_DIR / "backups"
ADMIN_LOG = Path("/var/log/sintra-admin.log")

# ---- Backup policy ----
BACKUP_KEEP_COUNT = 10  # retain last 10 .bak files; older ones auto-deleted

# ---- ETL run safety ----
# Maximum wall-clock seconds a manual run may take before we kill it.
# Observed reality: a SUCCESSFUL run took 226s (Stage 7 "full lookback" is the
# slow part), and a wedged run hung for 14+ min. So 300s was too tight — it
# would kill a slow-but-working run. 600s (10 min) gives a genuine run room to
# finish while still catching indefinite hangs (which run for hours otherwise).
ETL_MAX_RUNTIME_SECONDS = 1800

# ---- Cron management ----
# Cron entries live in root's crontab (verified earlier)
# We use a marker comment so we can identify SINTRA's entry safely.
CRON_MARKER = "# SINTRA-ADMIN-MANAGED"
CRON_BASE_COMMAND = (
    "flock -n /tmp/sintra.lock bash -c "
    "'cd /root/sintra-stability/etl && "
    "python3 sintra_pipeline.py >> /root/sintra-stability/logs/pipeline.log 2>&1'"
)

# Mapping from UI label to cron schedule prefix
# Note: 30s mode uses a wrapper since cron's minimum is 1 minute
INTERVAL_TO_CRON = {
    "5min":   "*/5 * * * * " + CRON_BASE_COMMAND,
    "15min":  "*/15 * * * * " + CRON_BASE_COMMAND,
    "30min":  "*/30 * * * * " + CRON_BASE_COMMAND,
    "1h":     "0 * * * * " + CRON_BASE_COMMAND,
    "normal": "*/5 * * * * " + CRON_BASE_COMMAND,  # alias for 5min
}

VALID_INTERVALS = list(INTERVAL_TO_CRON.keys())

# Intervals shorter than the typical run time. A run takes ~226s on the live
# server, so anything below ~5 min will cause runs to queue/skip rather than
# run at the selected frequency. The API accepts these (Karsten asked for them)
# but returns a warning so the operator isn't misled. The flock makes them safe
# — extra ticks simply skip when a run is already in progress.
INTERVALS_BELOW_RUNTIME = {"30s", "1min"}

# Approx observed run time, for the warning message. Not used for control —
# purely informational. Measured on the live deployment (a successful run
# took 226s; Stage 7 current-state computation is the slow part).
TYPICAL_RUN_SECONDS = 226

# ---- InfluxDB (audit + run status) ----
# Read from environment via .env so token never goes in the repo
INFLUX_URL = os.getenv("INFLUX_URL", "http://localhost:8086")
INFLUX_ORG = os.getenv("INFLUX_ORG", "sintra")
INFLUX_ADMIN_BUCKET = os.getenv("INFLUX_ADMIN_BUCKET", "sintra_admin")
INFLUX_ADMIN_TOKEN = os.getenv("INFLUX_ADMIN_TOKEN", "")  # write-only token

# Measurements within sintra_admin
MEAS_AUDIT = "admin_audit"
MEAS_RUN_STATUS = "admin_run_status"

# ---- Auth ----
# Grafana auth-proxy forwards the username in this header
AUTH_HEADER = "X-WEBAUTH-USER"

# Non-reserved header the Grafana Infinity datasource CAN set (Grafana blocks
# X-WEBAUTH-USER as a static custom header). Optional — label only.
ADMIN_USER_HEADER = "X-Admin-User"

# Fallback actor name for the audit log when no username header is present.
DEFAULT_ACTOR = "grafana"

# Shared secret — required on every request when set. This is what protects
# the API once it's reachable from off-box (the Silva Grafana over the
# datacenter network). When empty, the API is loopback-only and the secret
# check is skipped. Set ADMIN_SHARED_SECRET in .env to enable.
ADMIN_SECRET_HEADER = "X-Admin-Secret"
ADMIN_SHARED_SECRET = os.getenv("ADMIN_SHARED_SECRET", "")

# Allowed source IPs for the API.
#   127.0.0.1 / ::1  — loopback (local Grafana, local curl)
#   82.165.98.79     — Silva (the production Grafana host) when exposed
# Loaded from env so it can be tuned without code changes; falls back to a
# sensible default that includes loopback + Silva.
_default_allowed = "127.0.0.1,::1,82.165.98.79"
ALLOWED_SOURCE_IPS = set(
    ip.strip()
    for ip in os.getenv("ALLOWED_SOURCE_IPS", _default_allowed).split(",")
    if ip.strip()
)

# ---- API server ----
API_HOST = "127.0.0.1"
API_PORT = 8765
