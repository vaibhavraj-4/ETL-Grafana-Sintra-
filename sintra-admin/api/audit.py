"""
Audit logging to InfluxDB.

Two measurements in the sintra_admin bucket:
  admin_audit       — one row per state-changing action (config change, rollback)
  admin_run_status  — one row per ETL run (added in Phase 4)

Design principle: audit failures must NEVER block the operation. If InfluxDB
is down, we log a warning and carry on. The config change still happened and
is recorded in the service log; losing the InfluxDB audit row is degraded but
not fatal. (We never want "InfluxDB is down" to mean "you can't fix config".)
"""

import logging
import time
from typing import Any, Optional

from . import settings

log = logging.getLogger("sintra-admin.audit")

# Lazy InfluxDB client — created on first use, reused afterwards.
_client = None
_write_api = None


def _get_write_api():
    """
    Return a cached InfluxDB write API, or None if not configured / unavailable.
    Never raises — returns None on any failure so callers can degrade gracefully.
    """
    global _client, _write_api

    if _write_api is not None:
        return _write_api

    if not settings.INFLUX_ADMIN_TOKEN:
        log.warning("INFLUX_ADMIN_TOKEN not set — audit rows will not be written")
        return None

    try:
        from influxdb_client import InfluxDBClient
        from influxdb_client.client.write_api import SYNCHRONOUS

        _client = InfluxDBClient(
            url=settings.INFLUX_URL,
            token=settings.INFLUX_ADMIN_TOKEN,
            org=settings.INFLUX_ORG,
            timeout=5000,  # 5s — don't hang the API if InfluxDB is slow
        )
        _write_api = _client.write_api(write_options=SYNCHRONOUS)
        log.info("InfluxDB audit client initialised")
        return _write_api
    except Exception as e:
        log.warning(f"Could not initialise InfluxDB client: {e}")
        return None


def _escape_tag(value: str) -> str:
    """InfluxDB line-protocol tag escaping (commas, spaces, equals)."""
    return str(value).replace(",", "\\,").replace(" ", "\\ ").replace("=", "\\=")


def write_audit(
    user: str,
    action: str,
    parameter: str = "-",
    old_value: Any = None,
    new_value: Any = None,
    source_ip: str = "",
    success: bool = True,
    error_msg: str = "",
) -> bool:
    """
    Write one audit row. Returns True if written, False if skipped/failed.
    Never raises — audit must not break the operation it's recording.

    Args:
      user       — Grafana username from auth-proxy header
      action     — config_update | config_rollback | etl_trigger | etl_force |
                   schedule_change
      parameter  — the config key changed, or "-" for non-config actions
      old_value  — previous value (any type; stringified for storage)
      new_value  — new value (any type; stringified)
      source_ip  — request remote address
      success    — whether the action succeeded
      error_msg  — error text if it failed
    """
    write_api = _get_write_api()
    if write_api is None:
        # Degraded mode — log to service log so we don't lose the record entirely
        log.info(
            f"AUDIT (not persisted to InfluxDB): user={user} action={action} "
            f"param={parameter} {old_value!r} -> {new_value!r} "
            f"success={success} error={error_msg!r}"
        )
        return False

    try:
        from influxdb_client import Point

        point = (
            Point(settings.MEAS_AUDIT)
            .tag("user", _escape_tag(user))
            .tag("action", _escape_tag(action))
            .tag("parameter", _escape_tag(parameter))
            .field("old_value", "" if old_value is None else str(old_value))
            .field("new_value", "" if new_value is None else str(new_value))
            .field("source_ip", source_ip)
            .field("success", bool(success))
            .field("error_msg", error_msg)
            .time(time.time_ns())
        )
        write_api.write(bucket=settings.INFLUX_ADMIN_BUCKET, record=point)
        return True
    except Exception as e:
        # Log but do not raise — the underlying operation already happened
        log.warning(f"Failed to write audit row: {e}")
        return False


def write_run_status(
    trigger: str,
    user: str,
    duration_seconds: float,
    exit_code: int,
    rows_processed: Optional[int] = None,
    error_msg: str = "",
) -> bool:
    """
    Write one ETL run-status row. Used by Phase 4 (ETL trigger).
    Returns True if written, False otherwise. Never raises.

    Args:
      trigger          — manual | force | cron
      user             — who triggered it (or "system" for cron)
      duration_seconds — wall-clock run time
      exit_code        — process exit code (0 = success)
      rows_processed   — optional, parsed from pipeline log
      error_msg        — error text if the run failed
    """
    write_api = _get_write_api()
    if write_api is None:
        log.info(
            f"RUN_STATUS (not persisted): trigger={trigger} user={user} "
            f"duration={duration_seconds}s exit={exit_code}"
        )
        return False

    try:
        from influxdb_client import Point

        point = (
            Point(settings.MEAS_RUN_STATUS)
            .tag("trigger", _escape_tag(trigger))
            .tag("user", _escape_tag(user))
            .field("duration_seconds", float(duration_seconds))
            .field("exit_code", int(exit_code))
            .field("error_msg", error_msg)
        )
        if rows_processed is not None:
            point = point.field("rows_processed", int(rows_processed))
        point = point.time(time.time_ns())

        write_api.write(bucket=settings.INFLUX_ADMIN_BUCKET, record=point)
        return True
    except Exception as e:
        log.warning(f"Failed to write run-status row: {e}")
        return False


def read_audit(limit: int = 50) -> list[dict[str, Any]]:
    """
    Read recent audit rows, newest first. Returns a list of dicts.
    Returns empty list (not error) if InfluxDB is unreachable — the UI
    should show "no audit data" rather than break.
    """
    if not settings.INFLUX_ADMIN_TOKEN:
        return []

    try:
        from influxdb_client import InfluxDBClient

        client = InfluxDBClient(
            url=settings.INFLUX_URL,
            token=settings.INFLUX_ADMIN_TOKEN,
            org=settings.INFLUX_ORG,
            timeout=5000,
        )
        query = f'''
from(bucket: "{settings.INFLUX_ADMIN_BUCKET}")
  |> range(start: -90d)
  |> filter(fn: (r) => r._measurement == "{settings.MEAS_AUDIT}")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> sort(columns: ["_time"], desc: true)
  |> limit(n: {int(limit)})
'''
        tables = client.query_api().query(query, org=settings.INFLUX_ORG)
        rows = []
        for table in tables:
            for record in table.records:
                rows.append({
                    "time": record.get_time().isoformat() if record.get_time() else None,
                    "user": record.values.get("user", ""),
                    "action": record.values.get("action", ""),
                    "parameter": record.values.get("parameter", ""),
                    "old_value": record.values.get("old_value", ""),
                    "new_value": record.values.get("new_value", ""),
                    "source_ip": record.values.get("source_ip", ""),
                    "success": record.values.get("success", None),
                    "error_msg": record.values.get("error_msg", ""),
                })
        client.close()
        return rows
    except Exception as e:
        log.warning(f"Failed to read audit rows: {e}")
        return []
