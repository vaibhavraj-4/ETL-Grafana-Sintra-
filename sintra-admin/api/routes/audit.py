"""
Audit read endpoint.

  GET /audit?limit=50 — recent audit rows, newest first.

Used by the Grafana audit-log table panel. Read-only.
"""

from fastapi import APIRouter, Depends, Query
from .. import audit
from ..auth import get_authenticated_user

router = APIRouter(prefix="/audit", tags=["audit"])


@router.get("")
def get_audit(
    limit: int = Query(default=50, ge=1, le=500),
    user: str = Depends(get_authenticated_user),
):
    """
    Return recent audit rows. If InfluxDB is unreachable, returns an empty
    list rather than an error — the UI shows 'no audit data' gracefully.
    """
    rows = audit.read_audit(limit=limit)
    return {"count": len(rows), "audit": rows}
