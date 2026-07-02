"""
Health and status endpoints.

GET /health      — basic liveness check, no auth required (used by systemd)
GET /health/full — deeper check including InfluxDB connectivity, requires auth
"""

from fastapi import APIRouter, Depends, Request
from pathlib import Path
import time
from .. import settings
from ..auth import get_authenticated_user

router = APIRouter()


@router.get("/health")
def health(request: Request):
    """
    Liveness check. No auth required so systemd / monitoring can hit it.
    Returns 200 if the API is running.
    """
    return {
        "status": "ok",
        "service": "sintra-admin",
        "timestamp": int(time.time()),
    }


@router.get("/health/full")
def health_full(user: str = Depends(get_authenticated_user)):
    """
    Deeper health check. Verifies:
      - Pipeline config file is readable
      - Pipeline script exists
      - Backup directory is writable
    Requires auth so we can identify who's calling it.
    """
    checks = {}

    # Config file readable?
    try:
        checks["config_readable"] = settings.PIPELINE_CONFIG.is_file() \
            and settings.PIPELINE_CONFIG.stat().st_size > 0
    except Exception as e:
        checks["config_readable"] = False
        checks["config_error"] = str(e)

    # Pipeline script exists?
    checks["pipeline_script_exists"] = settings.PIPELINE_SCRIPT.is_file()

    # Backup dir writable?
    try:
        testfile = settings.BACKUP_DIR / ".write_test"
        testfile.write_text("ok")
        testfile.unlink()
        checks["backup_dir_writable"] = True
    except Exception as e:
        checks["backup_dir_writable"] = False
        checks["backup_error"] = str(e)

    all_ok = all(v for k, v in checks.items() if isinstance(v, bool))

    return {
        "status": "ok" if all_ok else "degraded",
        "user": user,
        "checks": checks,
        "timestamp": int(time.time()),
    }
