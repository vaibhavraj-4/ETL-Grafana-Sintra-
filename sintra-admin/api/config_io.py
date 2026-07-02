"""
Config file I/O — read, write, backup, rotate.

Hard rules:
  - Comments and formatting in config.yaml must be preserved across writes.
  - Every write creates a timestamped .bak BEFORE writing the new file.
  - Writes are atomic: write to a temp file, then rename. Never partial writes.
  - Backups are auto-rotated: keep the last BACKUP_KEEP_COUNT files.

Library choice:
  ruamel.yaml in round_trip mode. PyYAML cannot preserve comments — we need
  ruamel for the user-facing config.yaml which is heavily commented.
"""

import logging
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from ruamel.yaml import YAML

from . import settings

log = logging.getLogger("sintra-admin.config_io")

# Single YAML instance — round_trip mode preserves comments, ordering, quotes.
_yaml = YAML(typ="rt")
_yaml.preserve_quotes = True
_yaml.indent(mapping=2, sequence=4, offset=2)


# ───────────────────────────────────────────────────────────────────────────
# Read
# ───────────────────────────────────────────────────────────────────────────

def read_config() -> dict[str, Any]:
    """
    Load the pipeline config and return as a dict.
    Returns the ruamel.yaml CommentedMap which is dict-compatible but also
    preserves comments — important for the round-trip back to disk.
    """
    if not settings.PIPELINE_CONFIG.is_file():
        raise FileNotFoundError(f"Config not found: {settings.PIPELINE_CONFIG}")

    with open(settings.PIPELINE_CONFIG, "r") as f:
        data = _yaml.load(f)

    if data is None:
        raise ValueError(f"Config file is empty: {settings.PIPELINE_CONFIG}")

    return data


def read_config_as_plain_dict() -> dict[str, Any]:
    """
    Same as read_config() but converts the CommentedMap to a plain dict.
    Use this when sending config to the API client — JSON-serialisable.

    NOTE: this returns the RAW config including secrets. Callers that send
    the result to a client MUST redact first — use redact_secrets().
    """
    data = read_config()
    return _to_plain_dict(data)


# Field-name substrings that indicate a secret. Any key containing one of
# these (case-insensitive) is masked before leaving the server.
_SECRET_MARKERS = ("token", "password", "secret", "passwd", "api_key", "apikey")

REDACTED = "***redacted***"


def redact_secrets(config: dict[str, Any]) -> dict[str, Any]:
    """
    Return a copy of config with secret-bearing fields masked.
    Used before sending config to any client. Does not modify the input.
    """
    out = {}
    for key, value in config.items():
        lower = key.lower()
        if any(marker in lower for marker in _SECRET_MARKERS):
            out[key] = REDACTED
        else:
            out[key] = value
    return out


def _to_plain_dict(obj: Any) -> Any:
    """Recursively convert ruamel CommentedMap/CommentedSeq to plain dict/list."""
    if hasattr(obj, "items"):  # CommentedMap or dict
        return {k: _to_plain_dict(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_to_plain_dict(v) for v in obj]
    return obj


# ───────────────────────────────────────────────────────────────────────────
# Backup
# ───────────────────────────────────────────────────────────────────────────

def backup_config() -> Path:
    """
    Copy the current config to backups/ with a UTC timestamp.
    Returns the path of the new backup file.
    Auto-rotates: keeps the most recent BACKUP_KEEP_COUNT files only.
    """
    settings.BACKUP_DIR.mkdir(parents=True, exist_ok=True)

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S-%f")
    backup_path = settings.BACKUP_DIR / f"config.yaml.{ts}.bak"

    # Use copy2 to preserve mtime / permissions
    shutil.copy2(settings.PIPELINE_CONFIG, backup_path)
    log.info(f"Created backup: {backup_path.name}")

    _rotate_backups()
    return backup_path


def _rotate_backups() -> None:
    """Delete oldest backups beyond BACKUP_KEEP_COUNT. Newest are kept.

    Sort by filename (not mtime) because copy2 preserves the source mtime,
    making mtime unreliable for ordering. The filename timestamp is accurate.
    """
    backups = sorted(
        settings.BACKUP_DIR.glob("config.yaml.*.bak"),
        key=lambda p: p.name,
        reverse=True,
    )
    for old in backups[settings.BACKUP_KEEP_COUNT:]:
        try:
            old.unlink()
            log.info(f"Rotated out old backup: {old.name}")
        except OSError as e:
            log.warning(f"Could not delete old backup {old.name}: {e}")


def list_backups() -> list[dict[str, Any]]:
    """Return metadata for each existing backup, newest first.

    Note: the backup's true creation time is encoded in its FILENAME, because
    shutil.copy2 preserves the *source* file's mtime (which would otherwise
    make the listing show the original config's mtime, not the backup time).
    We parse the filename timestamp for an accurate created-at value.
    """
    if not settings.BACKUP_DIR.is_dir():
        return []

    items = []
    for p in sorted(
        settings.BACKUP_DIR.glob("config.yaml.*.bak"),
        key=lambda p: p.name,  # filename sorts chronologically (timestamp format)
        reverse=True,
    ):
        st = p.stat()
        created_iso = _parse_backup_timestamp(p.name)
        items.append({
            "file": p.name,
            "size_bytes": st.st_size,
            "created_iso": created_iso,
        })
    return items


def _parse_backup_timestamp(filename: str) -> Optional[str]:
    """
    Extract the creation timestamp from a backup filename and return ISO format.
    Filename format: config.yaml.YYYY-MM-DD_HH-MM-SS-ffffff.bak
    Returns None if the filename doesn't match the expected pattern.
    """
    try:
        # Strip prefix 'config.yaml.' and suffix '.bak'
        stamp = filename[len("config.yaml."):-len(".bak")]
        dt = datetime.strptime(stamp, "%Y-%m-%d_%H-%M-%S-%f")
        return dt.replace(tzinfo=timezone.utc).isoformat()
    except (ValueError, IndexError):
        return None


# ───────────────────────────────────────────────────────────────────────────
# Write
# ───────────────────────────────────────────────────────────────────────────

def write_config_updates(updates: dict[str, Any]) -> Path:
    """
    Apply a partial update to the config file.

    1. Read the current config (preserving comments).
    2. Apply each key from `updates`. Keys NOT in `updates` are untouched.
    3. Create a backup of the current file.
    4. Write the new config atomically (temp file + rename).

    Returns the backup file path so the caller can record it for rollback.

    Raises:
      KeyError if `updates` contains a key that doesn't exist in config.yaml.
        (We never CREATE new keys — only modify existing ones.)
    """
    if not updates:
        raise ValueError("No updates provided")

    # 1. Read current
    current = read_config()

    # 2. Validate every key exists
    missing = [k for k in updates if k not in current]
    if missing:
        raise KeyError(
            f"Cannot create new keys via PATCH: {missing}. "
            "Only existing keys can be updated."
        )

    # 3. Backup BEFORE we change anything
    backup_path = backup_config()

    # 4. Apply updates in place — keeps CommentedMap structure intact
    for key, value in updates.items():
        current[key] = value

    # 5. Atomic write: write to temp file, then rename
    tmp_path = settings.PIPELINE_CONFIG.with_suffix(".yaml.tmp")
    try:
        with open(tmp_path, "w") as f:
            _yaml.dump(current, f)
        # Rename is atomic on POSIX
        os.replace(tmp_path, settings.PIPELINE_CONFIG)
        log.info(f"Wrote config update: keys={list(updates.keys())}")
    except Exception:
        # Best-effort cleanup; rename never happened so config.yaml unchanged
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    return backup_path


def restore_from_backup(backup_filename: str) -> Path:
    """
    Restore config.yaml from a backup file. Creates a backup of the current
    file FIRST (so the rollback itself is reversible).

    Args:
      backup_filename: The basename (e.g. 'config.yaml.2026-05-27_10-30-00.bak'),
        not a full path. Caller passes what list_backups() returned.

    Returns the path of the pre-rollback backup (for audit trail).
    """
    # Path validation — never accept absolute paths or path traversal
    if "/" in backup_filename or ".." in backup_filename:
        raise ValueError(f"Invalid backup filename: {backup_filename}")

    src = settings.BACKUP_DIR / backup_filename
    if not src.is_file():
        raise FileNotFoundError(f"Backup not found: {backup_filename}")

    # Backup the CURRENT config first so the rollback is reversible
    pre_rollback_backup = backup_config()

    # Copy the backup over the live config
    shutil.copy2(src, settings.PIPELINE_CONFIG)
    log.info(f"Restored config from: {backup_filename}")
    return pre_rollback_backup
