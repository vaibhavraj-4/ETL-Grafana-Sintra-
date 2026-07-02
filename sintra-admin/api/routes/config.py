"""
Config endpoints.

  GET   /config              — return current config.yaml as JSON
  GET   /config/editable     — return only the keys editable via this API
  POST  /config/update       — partial update with validation + backup
  POST  /config/rollback     — restore from a specified backup file
  GET   /config/backups      — list available backup files
"""

import logging
from typing import Any
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field, ValidationError

from .. import config_io, validators, audit
from ..auth import get_authenticated_user
from ..validators import ConfigUpdate, EDITABLE_KEYS

log = logging.getLogger("sintra-admin.routes.config")

router = APIRouter(prefix="/config", tags=["config"])


# ───────────────────────────────────────────────────────────────────────────
# GET — read
# ───────────────────────────────────────────────────────────────────────────

@router.get("")
def get_config(user: str = Depends(get_authenticated_user)):
    """
    Full config dump with secrets redacted. Read-only; safe to call frequently.
    Token/password/secret fields are masked — operators see structure and
    non-sensitive values, never the actual credentials.
    """
    try:
        data = config_io.read_config_as_plain_dict()
    except FileNotFoundError as e:
        raise HTTPException(status_code=500, detail=str(e))
    except Exception as e:
        log.exception("Failed to read config")
        raise HTTPException(status_code=500, detail=f"Read failed: {e}")

    return {
        "config": config_io.redact_secrets(data),
        "editable_keys": sorted(EDITABLE_KEYS),
    }


@router.get("/editable")
def get_editable(user: str = Depends(get_authenticated_user)):
    """
    Return only the keys that can be updated through this API, with their
    current values. Used by the Grafana form to populate input fields.
    """
    try:
        full = config_io.read_config_as_plain_dict()
    except Exception as e:
        log.exception("Failed to read config")
        raise HTTPException(status_code=500, detail=f"Read failed: {e}")

    editable = {k: full.get(k) for k in EDITABLE_KEYS if k in full}
    return {"current": editable, "editable_keys": sorted(EDITABLE_KEYS)}


# ───────────────────────────────────────────────────────────────────────────
# POST — update
# ───────────────────────────────────────────────────────────────────────────

@router.post("/update")
def update_config(
    update: ConfigUpdate,
    request: Request,
    user: str = Depends(get_authenticated_user),
):
    """
    Apply a partial update. The body should contain only the keys to change.

    Flow:
      1. Pydantic validates types + ranges + intra-patch ordering.
         (FastAPI returns 422 automatically on Pydantic errors.)
      2. We then validate inter-field ordering against the live config.
      3. Backup → atomic write → audit row.
    """
    src_ip = request.client.host if request.client else ""
    updates = update.as_updates_dict()
    if not updates:
        raise HTTPException(
            status_code=400,
            detail="Request body must contain at least one editable field",
        )

    # Cross-patch validation against current on-disk values
    try:
        current = config_io.read_config_as_plain_dict()
        validators.validate_against_current(updates, current)
    except ValueError as e:
        # Record the rejected attempt for the audit trail
        for k, v in updates.items():
            audit.write_audit(
                user=user, action="config_update", parameter=k,
                old_value=current.get(k) if "current" in dir() else None,
                new_value=v, source_ip=src_ip, success=False, error_msg=str(e),
            )
        raise HTTPException(status_code=422, detail=str(e))
    except Exception as e:
        log.exception("Failed to read current config for validation")
        raise HTTPException(status_code=500, detail=f"Read failed: {e}")

    # Detect no-op (caller sent values identical to current)
    no_op = all(current.get(k) == v for k, v in updates.items())
    if no_op:
        return {
            "applied": False,
            "reason": "No values changed (caller sent same as current).",
            "user": user,
            "updates": updates,
        }

    # Capture before-values for audit + response
    before = {k: current.get(k) for k in updates}

    # Write
    try:
        backup_path = config_io.write_config_updates(updates)
    except (KeyError, ValueError) as e:
        for k, v in updates.items():
            audit.write_audit(
                user=user, action="config_update", parameter=k,
                old_value=before[k], new_value=v, source_ip=src_ip,
                success=False, error_msg=str(e),
            )
        raise HTTPException(status_code=422, detail=str(e))
    except Exception as e:
        log.exception("Failed to write config")
        raise HTTPException(status_code=500, detail=f"Write failed: {e}")

    log.info(
        f"POST /config/update by user={user}: "
        f"changes={ {k: f'{before[k]} -> {updates[k]}' for k in updates} } "
        f"backup={backup_path.name}"
    )

    # Audit row per changed parameter
    for k, v in updates.items():
        audit.write_audit(
            user=user, action="config_update", parameter=k,
            old_value=before[k], new_value=v, source_ip=src_ip,
            success=True, error_msg="",
        )

    return {
        "applied": True,
        "user": user,
        "changes": {k: {"old": before[k], "new": updates[k]} for k in updates},
        "backup_file": backup_path.name,
    }


# ───────────────────────────────────────────────────────────────────────────
# Rollback
# ───────────────────────────────────────────────────────────────────────────

class RollbackRequest(BaseModel):
    backup_file: str = Field(
        ...,
        description="Backup filename as returned by GET /config/backups "
                    "(basename only, e.g. 'config.yaml.2026-05-27_10-30-00.bak')",
        examples=["config.yaml.2026-05-27_10-30-00.bak"],
    )


@router.post("/rollback")
def rollback_config(
    body: RollbackRequest,
    request: Request,
    user: str = Depends(get_authenticated_user),
):
    """
    Restore config.yaml from a previous backup. The current file is itself
    backed up first so the rollback is reversible.
    """
    src_ip = request.client.host if request.client else ""
    try:
        pre_rollback_backup = config_io.restore_from_backup(body.backup_file)
    except FileNotFoundError as e:
        audit.write_audit(
            user=user, action="config_rollback", parameter=body.backup_file,
            source_ip=src_ip, success=False, error_msg=str(e),
        )
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        audit.write_audit(
            user=user, action="config_rollback", parameter=body.backup_file,
            source_ip=src_ip, success=False, error_msg=str(e),
        )
        raise HTTPException(status_code=422, detail=str(e))
    except Exception as e:
        log.exception("Rollback failed")
        raise HTTPException(status_code=500, detail=f"Rollback failed: {e}")

    log.info(
        f"POST /config/rollback by user={user}: "
        f"restored from={body.backup_file} "
        f"pre_rollback_backup={pre_rollback_backup.name}"
    )

    audit.write_audit(
        user=user, action="config_rollback", parameter=body.backup_file,
        old_value=pre_rollback_backup.name, new_value=body.backup_file,
        source_ip=src_ip, success=True, error_msg="",
    )

    return {
        "restored_from": body.backup_file,
        "pre_rollback_backup": pre_rollback_backup.name,
        "user": user,
    }


# ───────────────────────────────────────────────────────────────────────────
# Backups listing
# ───────────────────────────────────────────────────────────────────────────

@router.get("/backups")
def list_backups(user: str = Depends(get_authenticated_user)):
    """List available config backups, newest first."""
    return {"backups": config_io.list_backups()}
