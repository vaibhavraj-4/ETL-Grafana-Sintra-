"""
ETL pipeline control.

Launches the SINTRA pipeline as a subprocess, asynchronously (in a background
thread) because a run takes ~80-85s — far too long to hold an HTTP request open.

Concurrency rules:
  - Only ONE manual run at a time (tracked by _run_state).
  - Respect the existing cron flock (/tmp/sintra.lock). If cron is mid-run,
    a manual trigger is refused with a clear message rather than colliding.
  - We use the SAME flock the cron job uses, so manual + cron runs are mutually
    exclusive automatically.

Status:
  - In-memory _run_state tracks the currently-running / last manual run.
  - On completion we write a run-status row to InfluxDB (audit.write_run_status).
  - GET /etl/status merges in-memory state with the pipeline's last_run.txt
    so status survives an API restart.
"""

import logging
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from . import settings, audit

log = logging.getLogger("sintra-admin.etl_control")


# ───────────────────────────────────────────────────────────────────────────
# In-memory run state (single manual run at a time)
# ───────────────────────────────────────────────────────────────────────────

_lock = threading.Lock()
_run_state: dict[str, Any] = {
    "running": False,
    "trigger": None,       # "manual" | "force"
    "user": None,
    "started_at": None,    # unix seconds
    "finished_at": None,
    "duration_seconds": None,
    "exit_code": None,
    "error_msg": "",
    "pid": None,
}


def _flock_held() -> bool:
    """
    Check whether the pipeline flock is currently held (i.e. a run is active,
    whether started by cron or by us). Uses `flock -n` in test mode: if we can
    grab the lock non-blocking, it's free, so we immediately release it.
    """
    try:
        # flock -n -E 99 <lock> true : exits 99 if lock is held, 0 if acquired
        result = subprocess.run(
            ["flock", "-n", "-E", "99", str(settings.ADMIN_RUN_LOCK), "true"],
            capture_output=True,
            timeout=5,
        )
        # exit 99 → lock currently held by someone else
        return result.returncode == 99
    except Exception as e:
        log.warning(f"Could not check flock state: {e}")
        # If we can't tell, assume not held (the flock in the run command
        # itself will still protect against a real collision).
        return False


def is_running() -> bool:
    """True if a manual/force run launched by us is currently in progress."""
    with _lock:
        return _run_state["running"]


def get_state() -> dict[str, Any]:
    """Return a copy of the current in-memory run state."""
    with _lock:
        return dict(_run_state)


# ───────────────────────────────────────────────────────────────────────────
# Launching
# ───────────────────────────────────────────────────────────────────────────

def trigger_run(user: str, force: bool = False) -> dict[str, Any]:
    """
    Start a pipeline run in the background. Returns immediately.

    Returns a dict describing the outcome of the *launch attempt*:
      {"started": True, "trigger": ..., "started_at": ...}        on success
      {"started": False, "reason": "..."}                          if refused

    Refused when:
      - a manual run we launched is still running
      - the cron flock is currently held (a cron run is in progress)
    """
    trigger = "force" if force else "manual"

    with _lock:
        if _run_state["running"]:
            return {
                "started": False,
                "reason": "A manual run is already in progress.",
                "current": dict(_run_state),
            }

    # Check the cron flock separately — a cron run may be active even if we
    # didn't launch it.
    if _flock_held():
        return {
            "started": False,
            "reason": "Pipeline is currently running (cron lock held). "
                      "Try again in a minute.",
        }

    # Mark running and spawn the worker thread
    with _lock:
        _run_state.update({
            "running": True,
            "trigger": trigger,
            "user": user,
            "started_at": time.time(),
            "finished_at": None,
            "duration_seconds": None,
            "exit_code": None,
            "error_msg": "",
            "pid": None,
        })

    thread = threading.Thread(
        target=_run_worker,
        args=(user, trigger, force),
        daemon=True,
        name=f"etl-run-{trigger}",
    )
    thread.start()

    log.info(f"ETL run launched: trigger={trigger} user={user}")
    return {
        "started": True,
        "trigger": trigger,
        "user": user,
        "started_at": _run_state["started_at"],
        "note": "Run started in background. Poll GET /etl/status for completion.",
    }


def _run_worker(user: str, trigger: str, force: bool) -> None:
    """
    Background worker: runs the pipeline under flock, captures result,
    updates state, writes run-status to InfluxDB.
    """
    start = time.time()
    exit_code = -1
    error_msg = ""
    pid = None

    # Build the command. We wrap in flock so manual runs are mutually exclusive
    # with cron runs (same lock file). flock -n returns immediately if held.
    cmd = [
        "flock", "-n", str(settings.ADMIN_RUN_LOCK),
        "python3", str(settings.PIPELINE_SCRIPT),
    ]
    if force:
        cmd.append("--force")

    try:
        with open(settings.PIPELINE_LOG, "a") as logf:
            logf.write(
                f"\n=== Manual {trigger} run via admin API "
                f"by {user} at {datetime.now(timezone.utc).isoformat()} ===\n"
            )
            logf.flush()
            proc = subprocess.Popen(
                cmd,
                stdout=logf,
                stderr=subprocess.STDOUT,
                cwd=str(settings.PIPELINE_DIR),
                start_new_session=True,  # own process group, so we can kill the
                                          # whole tree (flock + python child)
            )
            pid = proc.pid
            with _lock:
                _run_state["pid"] = pid

            # Wait with a timeout. A wedged run (e.g. Stage 7 hung on a dropped
            # source connection) must not block the pipeline forever — if it
            # exceeds the limit we terminate it so the flock is released.
            try:
                exit_code = proc.wait(timeout=settings.ETL_MAX_RUNTIME_SECONDS)
            except subprocess.TimeoutExpired:
                error_msg = (
                    f"Run exceeded {settings.ETL_MAX_RUNTIME_SECONDS}s limit "
                    f"— terminated. Pipeline may be hung (check Stage 7 / "
                    f"source connection)."
                )
                log.warning(f"ETL run timed out (pid={pid}): killing")
                exit_code = _kill_process_tree(proc)

        # flock returns exit code 1 if it couldn't get the lock (cron beat us
        # to it between our check and now). Treat that specially.
        if exit_code == 1 and _flock_held_by_other_after_fail():
            error_msg = "Could not acquire pipeline lock (cron run started first)."
    except FileNotFoundError as e:
        error_msg = f"Pipeline script or flock not found: {e}"
        log.exception(error_msg)
    except Exception as e:
        error_msg = f"Run failed to launch: {e}"
        log.exception(error_msg)

    duration = time.time() - start

    with _lock:
        _run_state.update({
            "running": False,
            "finished_at": time.time(),
            "duration_seconds": round(duration, 1),
            "exit_code": exit_code,
            "error_msg": error_msg,
        })

    log.info(
        f"ETL run finished: trigger={trigger} user={user} "
        f"exit={exit_code} duration={duration:.1f}s "
        f"{'error=' + error_msg if error_msg else ''}"
    )

    # Persist run status to InfluxDB (best-effort)
    audit.write_run_status(
        trigger=trigger,
        user=user,
        duration_seconds=round(duration, 1),
        exit_code=exit_code,
        error_msg=error_msg,
    )
    # Also write an audit row so the audit table shows the trigger action
    audit.write_audit(
        user=user,
        action=f"etl_{trigger}",
        parameter="-",
        old_value=None,
        new_value=f"exit={exit_code}",
        source_ip="",
        success=(exit_code == 0),
        error_msg=error_msg,
    )


def _flock_held_by_other_after_fail() -> bool:
    """Helper: after a flock-exit-1, confirm the lock is genuinely held."""
    return _flock_held()


def _kill_process_tree(proc: subprocess.Popen) -> int:
    """
    Terminate a wedged run and its children. Because we launched with
    start_new_session=True, the flock wrapper and the python pipeline share
    a process group (== the flock PID). We signal the whole group.

    Escalation: SIGTERM first (graceful), wait briefly, then SIGKILL.
    Returns the process exit code (will be negative — signal number).
    """
    import os
    import signal

    pgid = proc.pid  # start_new_session makes the child a group leader

    # 1. SIGTERM the group
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        pass  # already gone
    except Exception as e:
        log.warning(f"SIGTERM to group {pgid} failed: {e}")

    # 2. Give it 10s to die gracefully
    try:
        return proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        pass

    # 3. Still alive — SIGKILL the group (handles the uninterruptible-sleep
    #    case where SIGTERM can't land until the IO wait returns)
    try:
        os.killpg(pgid, signal.SIGKILL)
        log.warning(f"Escalated to SIGKILL for group {pgid}")
    except ProcessLookupError:
        pass
    except Exception as e:
        log.warning(f"SIGKILL to group {pgid} failed: {e}")

    try:
        return proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        # Can't reap it (likely stuck in uninterruptible disk-wait). Report
        # a sentinel; the flock will be released by the kernel when the
        # process eventually dies.
        log.error(f"Could not reap process group {pgid} after SIGKILL")
        return -9


# ───────────────────────────────────────────────────────────────────────────
# Status
# ───────────────────────────────────────────────────────────────────────────

def read_last_run_txt() -> Optional[str]:
    """
    Read the pipeline's own last_run.txt (the incremental cursor it writes
    after each successful run). Returns the contents or None.
    """
    try:
        if settings.PIPELINE_LAST_RUN.is_file():
            return settings.PIPELINE_LAST_RUN.read_text().strip()
    except Exception as e:
        log.warning(f"Could not read last_run.txt: {e}")
    return None


def get_status() -> dict[str, Any]:
    """
    Build a status summary combining:
      - in-memory state of any run WE launched
      - the pipeline's last_run.txt cursor (survives API restarts)
      - the last run-status row from InfluxDB (if available)
    """
    state = get_state()

    # Pipeline's own cursor
    last_run_cursor = read_last_run_txt()

    # Last persisted run status from InfluxDB
    last_persisted = _read_last_run_status()

    # Health heuristic: pipeline is "healthy" if the cursor was updated within
    # the last 15 minutes (cron runs every 5 min, so 3 missed runs = unhealthy).
    healthy = None
    cursor_age_seconds = None
    if last_run_cursor:
        try:
            # last_run.txt holds an ISO timestamp or a unix epoch — try both
            cursor_dt = _parse_cursor(last_run_cursor)
            if cursor_dt:
                cursor_age_seconds = (
                    datetime.now(timezone.utc) - cursor_dt
                ).total_seconds()
                healthy = cursor_age_seconds < 900  # 15 min
        except Exception:
            pass

    return {
        "currently_running": state["running"],
        "current_run": {
            "trigger": state["trigger"],
            "user": state["user"],
            "started_at": state["started_at"],
            "pid": state["pid"],
        } if state["running"] else None,
        "last_manual_run": {
            "trigger": state["trigger"],
            "user": state["user"],
            "finished_at": state["finished_at"],
            "duration_seconds": state["duration_seconds"],
            "exit_code": state["exit_code"],
            "error_msg": state["error_msg"],
        } if state["finished_at"] else None,
        "last_persisted_run": last_persisted,
        "pipeline_cursor": last_run_cursor,
        "cursor_age_seconds": round(cursor_age_seconds, 0) if cursor_age_seconds else None,
        "healthy": healthy,
    }


def _parse_cursor(value: str) -> Optional[datetime]:
    """Parse last_run.txt content as either ISO timestamp or unix epoch."""
    value = value.strip()
    # Try unix epoch
    try:
        epoch = float(value)
        return datetime.fromtimestamp(epoch, timezone.utc)
    except ValueError:
        pass
    # Try ISO format
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def _read_last_run_status() -> Optional[dict[str, Any]]:
    """Read the most recent admin_run_status row from InfluxDB."""
    if not settings.INFLUX_ADMIN_TOKEN:
        return None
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
  |> range(start: -30d)
  |> filter(fn: (r) => r._measurement == "{settings.MEAS_RUN_STATUS}")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> sort(columns: ["_time"], desc: true)
  |> limit(n: 1)
'''
        tables = client.query_api().query(query, org=settings.INFLUX_ORG)
        for table in tables:
            for record in table.records:
                client.close()
                return {
                    "time": record.get_time().isoformat() if record.get_time() else None,
                    "trigger": record.values.get("trigger", ""),
                    "user": record.values.get("user", ""),
                    "duration_seconds": record.values.get("duration_seconds"),
                    "exit_code": record.values.get("exit_code"),
                    "error_msg": record.values.get("error_msg", ""),
                }
        client.close()
    except Exception as e:
        log.warning(f"Could not read last run status: {e}")
    return None
