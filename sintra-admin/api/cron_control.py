"""
Cron schedule control.

Reads and writes the SINTRA pipeline's cron entry in root's crontab. Used to
switch the ETL interval (30s / 1min / 5min / 15min / 1h / normal).

Safety:
  - Before any change, the FULL current crontab is backed up to a timestamped
    file under the admin backups dir. Rollback is a plain `crontab <file>`.
  - We identify the SINTRA line by matching 'sintra_pipeline.py'. Any other
    cron lines (unrelated jobs) are preserved untouched.
  - Writing uses `crontab -` (read new crontab from stdin), the standard
    atomic mechanism — cron picks up the change on its next minute tick.

Why we match on 'sintra_pipeline.py' rather than a marker comment:
  the existing deployed cron line has no marker, and we don't want to require
  the operator to hand-edit it first. Matching the script path is robust
  because that string is unique to the SINTRA job.
"""

import logging
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from . import settings

log = logging.getLogger("sintra-admin.cron_control")

# Substring that uniquely identifies the SINTRA pipeline cron line
_SINTRA_MATCH = "sintra_pipeline.py"


def _read_crontab() -> str:
    """Return the current crontab as a string. Empty string if none."""
    result = subprocess.run(
        ["crontab", "-l"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    # `crontab -l` exits 1 with "no crontab for user" if empty — that's fine
    if result.returncode != 0 and "no crontab" not in result.stderr.lower():
        raise RuntimeError(f"crontab -l failed: {result.stderr.strip()}")
    return result.stdout


def _write_crontab(content: str) -> None:
    """Install a new crontab from the given string (via `crontab -`)."""
    # Ensure trailing newline — crontab is picky
    if not content.endswith("\n"):
        content += "\n"
    result = subprocess.run(
        ["crontab", "-"],
        input=content,
        capture_output=True,
        text=True,
        timeout=10,
    )
    if result.returncode != 0:
        raise RuntimeError(f"crontab install failed: {result.stderr.strip()}")


def backup_crontab() -> Path:
    """Save the current crontab to a timestamped file. Returns its path."""
    settings.BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S-%f")
    path = settings.BACKUP_DIR / f"crontab.{ts}.bak"
    path.write_text(_read_crontab())
    log.info(f"Backed up crontab: {path.name}")
    _rotate_cron_backups()
    return path


def _rotate_cron_backups() -> None:
    """Keep only the last BACKUP_KEEP_COUNT crontab backups."""
    backups = sorted(
        settings.BACKUP_DIR.glob("crontab.*.bak"),
        key=lambda p: p.name,
        reverse=True,
    )
    for old in backups[settings.BACKUP_KEEP_COUNT:]:
        try:
            old.unlink()
        except OSError as e:
            log.warning(f"Could not delete old cron backup {old.name}: {e}")


def get_current_interval() -> dict:
    """
    Inspect the crontab and determine which interval the SINTRA job is on.

    Returns:
      {
        "interval": "5min" | "15min" | ... | "custom" | "none",
        "cron_line": "<the raw line>" | None,
        "matched": bool,
      }

    "custom" means a SINTRA line exists but doesn't match any of our known
    templates (e.g. someone hand-edited it). "none" means no SINTRA line found.
    """
    crontab = _read_crontab()
    sintra_lines = [
        ln for ln in crontab.splitlines()
        if _SINTRA_MATCH in ln and not ln.strip().startswith("#")
    ]

    if not sintra_lines:
        return {"interval": "none", "cron_line": None, "matched": False}

    line = sintra_lines[0].strip()

    # Match the schedule prefix (first 5 cron fields) against our templates
    detected = _detect_interval_from_line(line)
    return {
        "interval": detected or "custom",
        "cron_line": line,
        "matched": detected is not None,
    }


def _detect_interval_from_line(line: str) -> Optional[str]:
    """
    Identify which known interval a cron line represents, by comparing its
    schedule fields. Returns the interval name or None if it doesn't match.
    """
    # Extract the leading schedule (handles both '*/5 * * * *' and '* * * * *')
    # by comparing the first 5 whitespace-separated fields.
    fields = line.split()
    if len(fields) < 5:
        return None
    schedule = " ".join(fields[:5])

    schedule_map = {
        "* * * * *": None,        # ambiguous: 30s and 1min both use this
        "*/5 * * * *": "5min",
        "*/15 * * * *": "15min",
        "*/30 * * * *": "30min",
        "0 * * * *": "1h",
    }

    if schedule in schedule_map and schedule_map[schedule]:
        return schedule_map[schedule]

    # For the "* * * * *" case, distinguish 30s (has 'sleep 30') from 1min
    if schedule == "* * * * *":
        if "sleep 30" in line:
            return "30s"
        return "1min"

    return None


def set_interval(interval: str) -> dict:
    """
    Switch the SINTRA cron job to the given interval.

    1. Validate the interval.
    2. Back up the full crontab.
    3. Replace the SINTRA line (preserving all other lines) with the new
       template. If no SINTRA line exists, append the new one.
    4. Install the new crontab.

    Returns a dict with the outcome + any warning (e.g. for sub-runtime
    intervals that will queue/skip).

    Raises ValueError on an invalid interval.
    """
    if interval not in settings.INTERVAL_TO_CRON:
        raise ValueError(
            f"Unknown interval '{interval}'. "
            f"Valid: {', '.join(settings.VALID_INTERVALS)}"
        )

    new_line = settings.INTERVAL_TO_CRON[interval]

    # Back up before changing
    backup_path = backup_crontab()

    # Rebuild the crontab: drop existing SINTRA lines, keep everything else,
    # then add the new SINTRA line.
    crontab = _read_crontab()
    kept_lines = [
        ln for ln in crontab.splitlines()
        if _SINTRA_MATCH not in ln
    ]
    kept_lines.append(new_line)
    new_crontab = "\n".join(kept_lines) + "\n"

    _write_crontab(new_crontab)
    log.info(f"Cron interval set to '{interval}'")

    result = {
        "applied": True,
        "interval": interval,
        "cron_line": new_line,
        "crontab_backup": backup_path.name,
        "warning": None,
    }

    # Honest warning for intervals shorter than the run time
    if interval in settings.INTERVALS_BELOW_RUNTIME:
        result["warning"] = (
            f"A pipeline run takes ~{settings.TYPICAL_RUN_SECONDS}s on this "
            f"server. At the '{interval}' interval, runs will queue and skip "
            f"(the lock prevents overlap) rather than running every "
            f"{interval}. This is safe but the effective rate will be roughly "
            f"one run per {settings.TYPICAL_RUN_SECONDS}s, not per {interval}. "
            f"Consider 5min or longer for predictable scheduling."
        )

    return result


def restore_crontab(backup_filename: str) -> None:
    """Restore the full crontab from a backup file (rollback)."""
    if "/" in backup_filename or ".." in backup_filename:
        raise ValueError(f"Invalid backup filename: {backup_filename}")
    src = settings.BACKUP_DIR / backup_filename
    if not src.is_file():
        raise FileNotFoundError(f"Crontab backup not found: {backup_filename}")
    _write_crontab(src.read_text())
    log.info(f"Restored crontab from: {backup_filename}")
