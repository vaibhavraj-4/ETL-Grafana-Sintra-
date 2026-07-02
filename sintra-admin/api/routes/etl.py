"""
ETL control endpoints.

  POST /etl/run            — trigger a manual incremental run
  POST /etl/run?force=true — trigger a full force-reprocess
  GET  /etl/status         — current + last run status, pipeline health
"""

import logging
from fastapi import APIRouter, Depends, HTTPException, Request, Query

from .. import etl_control, audit
from ..auth import get_authenticated_user

log = logging.getLogger("sintra-admin.routes.etl")

router = APIRouter(prefix="/etl", tags=["etl"])


@router.post("/run")
def trigger_etl(
    request: Request,
    force: bool = Query(default=False, description="Full force-reprocess if true"),
    user: str = Depends(get_authenticated_user),
):
    """
    Launch a pipeline run in the background. Returns immediately with
    {"started": true} on success, or {"started": false, "reason": ...} if a
    run is already in progress (manual or cron).

    The run takes ~80-85s. Poll GET /etl/status for completion.
    """
    src_ip = request.client.host if request.client else ""
    result = etl_control.trigger_run(user=user, force=force)

    if not result["started"]:
        # Record the refused attempt so the audit trail is complete
        audit.write_audit(
            user=user,
            action="etl_force" if force else "etl_manual",
            parameter="-",
            new_value="refused",
            source_ip=src_ip,
            success=False,
            error_msg=result.get("reason", ""),
        )
        # 409 Conflict — a run is already happening
        raise HTTPException(status_code=409, detail=result["reason"])

    # Record the successful launch in the audit trail
    audit.write_audit(
        user=user,
        action="etl_force" if force else "etl_manual",
        parameter="-",
        new_value="started",
        source_ip=src_ip,
        success=True,
        error_msg="",
    )
    return result


@router.get("/status")
def etl_status(user: str = Depends(get_authenticated_user)):
    """
    Return current run state, last manual run result, last persisted run,
    the pipeline's incremental cursor, and a health flag.
    """
    return etl_control.get_status()
