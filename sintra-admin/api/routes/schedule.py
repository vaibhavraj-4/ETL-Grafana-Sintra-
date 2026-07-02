"""
Schedule control endpoints.

  GET  /schedule  — current ETL interval + available options
  POST /schedule  — switch interval (returns a warning for sub-runtime modes)
"""

import logging
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from .. import cron_control, audit, settings
from ..auth import get_authenticated_user

log = logging.getLogger("sintra-admin.routes.schedule")

router = APIRouter(prefix="/schedule", tags=["schedule"])


@router.get("")
def get_schedule(user: str = Depends(get_authenticated_user)):
    """Return the current interval and the list of available options."""
    try:
        current = cron_control.get_current_interval()
    except Exception as e:
        log.exception("Failed to read crontab")
        raise HTTPException(status_code=500, detail=f"Could not read schedule: {e}")

    return {
        "current": current,
        "options": settings.VALID_INTERVALS,
        "below_runtime": sorted(settings.INTERVALS_BELOW_RUNTIME),
        "typical_run_seconds": settings.TYPICAL_RUN_SECONDS,
    }


class ScheduleRequest(BaseModel):
    interval: str = Field(
        ...,
        description="One of: " + ", ".join(settings.VALID_INTERVALS),
        examples=["5min"],
    )


@router.post("")
def set_schedule(
    body: ScheduleRequest,
    request: Request,
    user: str = Depends(get_authenticated_user),
):
    """
    Change the ETL interval. Backs up the crontab first, swaps the SINTRA
    line, and installs the new crontab. Returns a warning for intervals
    shorter than the pipeline run time.
    """
    src_ip = request.client.host if request.client else ""

    # Capture the current interval for the audit before-value
    try:
        before = cron_control.get_current_interval().get("interval")
    except Exception:
        before = None

    try:
        result = cron_control.set_interval(body.interval)
    except ValueError as e:
        audit.write_audit(
            user=user, action="schedule_change", parameter="interval",
            old_value=before, new_value=body.interval, source_ip=src_ip,
            success=False, error_msg=str(e),
        )
        raise HTTPException(status_code=422, detail=str(e))
    except Exception as e:
        log.exception("Failed to set schedule")
        audit.write_audit(
            user=user, action="schedule_change", parameter="interval",
            old_value=before, new_value=body.interval, source_ip=src_ip,
            success=False, error_msg=str(e),
        )
        raise HTTPException(status_code=500, detail=f"Could not set schedule: {e}")

    audit.write_audit(
        user=user, action="schedule_change", parameter="interval",
        old_value=before, new_value=body.interval, source_ip=src_ip,
        success=True, error_msg=result.get("warning") or "",
    )

    result["user"] = user
    return result
