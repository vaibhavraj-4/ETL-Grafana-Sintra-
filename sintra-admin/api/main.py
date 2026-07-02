"""
SINTRA Admin Control API — entry point.

Run via:
    uvicorn api.main:app --host 127.0.0.1 --port 8765

In production this is launched by systemd (sintra-admin.service).
"""

import logging
import sys
from pathlib import Path

from fastapi import FastAPI
from dotenv import load_dotenv

from . import settings
from .routes import health, config as config_route, audit as audit_route, etl as etl_route, schedule as schedule_route


# ---- Logging ----
# Log to stdout (captured by systemd) and to a file we can tail.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(settings.ADMIN_LOG, mode="a")
        if settings.ADMIN_LOG.parent.exists()
        else logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger("sintra-admin")


# ---- Load environment ----
# .env file holds the InfluxDB token; not committed to source control
ENV_FILE = settings.ADMIN_DIR / ".env"
if ENV_FILE.exists():
    load_dotenv(ENV_FILE)
    log.info(f"Loaded environment from {ENV_FILE}")
else:
    log.warning(f"No .env file at {ENV_FILE} — InfluxDB writes will fail")


# ---- FastAPI app ----
app = FastAPI(
    title="SINTRA Admin Control API",
    description="Operational control surface for the SINTRA pipeline.",
    version="0.1.0",
    docs_url="/docs",
    redoc_url=None,
)


# ---- Routes ----
app.include_router(health.router, tags=["health"])
app.include_router(config_route.router)
app.include_router(audit_route.router)
app.include_router(etl_route.router)
app.include_router(schedule_route.router)


# ---- Startup checks ----
@app.on_event("startup")
def startup():
    log.info(f"SINTRA Admin API starting on {settings.API_HOST}:{settings.API_PORT}")

    # Sanity-check critical paths at startup
    issues = []
    if not settings.PIPELINE_CONFIG.is_file():
        issues.append(f"Pipeline config not found: {settings.PIPELINE_CONFIG}")
    if not settings.PIPELINE_SCRIPT.is_file():
        issues.append(f"Pipeline script not found: {settings.PIPELINE_SCRIPT}")
    if not settings.BACKUP_DIR.is_dir():
        issues.append(f"Backup dir missing: {settings.BACKUP_DIR}")
    if not settings.INFLUX_ADMIN_TOKEN:
        issues.append("INFLUX_ADMIN_TOKEN env var not set")

    if issues:
        for issue in issues:
            log.warning(f"STARTUP ISSUE: {issue}")
        log.warning("Some functionality will be unavailable until the above are fixed.")
    else:
        log.info("All startup checks passed.")


@app.on_event("shutdown")
def shutdown():
    log.info("SINTRA Admin API shutting down.")
