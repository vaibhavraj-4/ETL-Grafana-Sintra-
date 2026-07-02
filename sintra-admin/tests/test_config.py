"""
Phase 2 tests — config read/write, validation, backup, rollback.

Run with:
  cd /root/sintra-admin && python3 -m pytest tests/ -v
"""

import sys
import tempfile
from pathlib import Path
import pytest


# Make the api package importable
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from api import settings


# ───────────────────────────────────────────────────────────────────────────
# Fixtures — sandbox the filesystem so we don't touch the real config
# ───────────────────────────────────────────────────────────────────────────

SAMPLE_CONFIG = """\
# ═══════════════════════════════════════════════════════════════
# SINTRA Stability Analysis — Pipeline Configuration
# ═══════════════════════════════════════════════════════════════

conversion_factor: 10              # raw cm → mm

# Classification thresholds
green_threshold_mm: 30
yellow_threshold_mm: 80

# Jump thresholds
jump_threshold_50mm: 50
jump_threshold_100mm: 100
jump_threshold_200mm: 200

# Score weights
weight_jitter: 1.25
weight_jump: 10.0
weight_gap: 1.30

# Visibility thresholds (seconds since last seen)
visibility_visible_seconds: 60
visibility_recently_missing_seconds: 300
visibility_missing_seconds: 1800
"""


@pytest.fixture(autouse=True)
def sandbox_paths(tmp_path, monkeypatch):
    """
    Redirect every settings.* path to a temp directory. Each test gets a
    fresh sample config; backup directory starts empty.
    """
    config_path = tmp_path / "config.yaml"
    config_path.write_text(SAMPLE_CONFIG)

    backup_dir = tmp_path / "backups"
    backup_dir.mkdir()

    monkeypatch.setattr(settings, "PIPELINE_CONFIG", config_path)
    monkeypatch.setattr(settings, "BACKUP_DIR", backup_dir)
    # Allow the FastAPI TestClient's source IP
    monkeypatch.setattr(
        settings, "ALLOWED_SOURCE_IPS",
        {"127.0.0.1", "::1", "testclient"},
    )
    yield


@pytest.fixture
def client():
    from fastapi.testclient import TestClient
    from api.main import app
    return TestClient(app)


AUTH = {"X-WEBAUTH-USER": "shubham"}


# ───────────────────────────────────────────────────────────────────────────
# GET /config
# ───────────────────────────────────────────────────────────────────────────

def test_get_config_returns_full_dict(client):
    r = client.get("/config", headers=AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["config"]["green_threshold_mm"] == 30
    assert body["config"]["yellow_threshold_mm"] == 80
    assert "editable_keys" in body
    assert "green_threshold_mm" in body["editable_keys"]


def test_get_config_requires_auth(client, monkeypatch):
    # Access is gated by source-IP (and secret if set), not the username.
    # Remove the test client's IP from the allow-list → should be rejected.
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"10.0.0.99"})
    r = client.get("/config")
    assert r.status_code == 401


def test_get_editable_returns_only_editable_keys(client):
    r = client.get("/config/editable", headers=AUTH)
    assert r.status_code == 200
    body = r.json()
    # conversion_factor is NOT editable, so it should not appear
    assert "conversion_factor" not in body["current"]
    # green_threshold_mm IS editable, so it should appear with its current value
    assert body["current"]["green_threshold_mm"] == 30


def test_get_config_redacts_secrets(client):
    """GET /config must NEVER return tokens/passwords in plaintext."""
    # Add some secret fields to the sandboxed config
    cfg = settings.PIPELINE_CONFIG
    content = cfg.read_text()
    content += (
        "\nsource_influx_token: SECRET_TOKEN_VALUE_123"
        "\napi_password: hunter2"
        "\ntarget_influx_token: ANOTHER_SECRET"
        "\napi_username: someone@example.com\n"
    )
    cfg.write_text(content)

    r = client.get("/config", headers=AUTH)
    assert r.status_code == 200
    config = r.json()["config"]

    # Secrets must be masked
    assert config["source_influx_token"] == "***redacted***"
    assert config["api_password"] == "***redacted***"
    assert config["target_influx_token"] == "***redacted***"

    # Non-secret fields must still be visible
    assert config["green_threshold_mm"] == 30
    assert config["api_username"] == "someone@example.com"

    # The raw secret value must not appear anywhere in the response
    assert "SECRET_TOKEN_VALUE_123" not in r.text
    assert "hunter2" not in r.text
    assert "ANOTHER_SECRET" not in r.text


# ───────────────────────────────────────────────────────────────────────────
# PATCH /config — happy path
# ───────────────────────────────────────────────────────────────────────────

def test_patch_single_value(client):
    r = client.post("/config/update", json={"green_threshold_mm": 35}, headers=AUTH)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["applied"] is True
    assert body["changes"]["green_threshold_mm"] == {"old": 30, "new": 35}
    assert body["user"] == "shubham"
    assert body["backup_file"].startswith("config.yaml.")


def test_patch_persists_to_disk(client):
    client.post("/config/update", json={"green_threshold_mm": 35}, headers=AUTH)
    r = client.get("/config", headers=AUTH)
    assert r.json()["config"]["green_threshold_mm"] == 35


def test_patch_preserves_comments_after_write(client):
    client.post("/config/update", json={"green_threshold_mm": 35}, headers=AUTH)
    content = settings.PIPELINE_CONFIG.read_text()
    assert "SINTRA Stability Analysis" in content  # header comment preserved
    assert "raw cm → mm" in content                 # inline comment preserved


def test_patch_creates_backup(client):
    client.post("/config/update", json={"green_threshold_mm": 35}, headers=AUTH)
    backups = list(settings.BACKUP_DIR.glob("config.yaml.*.bak"))
    assert len(backups) == 1
    # Backup should contain the OLD value
    assert "green_threshold_mm: 30" in backups[0].read_text()


def test_patch_multiple_values(client):
    r = client.post(
        "/config/update",
        json={"green_threshold_mm": 35, "yellow_threshold_mm": 90},
        headers=AUTH,
    )
    assert r.status_code == 200
    assert r.json()["changes"]["green_threshold_mm"]["new"] == 35
    assert r.json()["changes"]["yellow_threshold_mm"]["new"] == 90


def test_patch_noop_when_values_unchanged(client):
    r = client.post("/config/update", json={"green_threshold_mm": 30}, headers=AUTH)
    assert r.status_code == 200
    assert r.json()["applied"] is False
    # No backup should be created on no-op
    assert not list(settings.BACKUP_DIR.glob("*.bak"))


# ───────────────────────────────────────────────────────────────────────────
# PATCH /config — validation
# ───────────────────────────────────────────────────────────────────────────

def test_patch_rejects_out_of_range(client):
    r = client.post("/config/update", json={"green_threshold_mm": 5000}, headers=AUTH)
    assert r.status_code == 422
    # File should be unchanged
    assert settings.PIPELINE_CONFIG.read_text().count("green_threshold_mm: 30") == 1


def test_patch_rejects_wrong_type(client):
    r = client.post("/config/update", json={"green_threshold_mm": "abc"}, headers=AUTH)
    assert r.status_code == 422


def test_patch_rejects_intra_patch_ordering_violation(client):
    """green=100, yellow=50 in same patch — green must be < yellow."""
    r = client.post(
        "/config/update",
        json={"green_threshold_mm": 100, "yellow_threshold_mm": 50},
        headers=AUTH,
    )
    assert r.status_code == 422


def test_patch_rejects_cross_patch_ordering_violation(client):
    """Only green=90 sent; on-disk yellow=80. After update green > yellow."""
    r = client.post("/config/update", json={"green_threshold_mm": 90}, headers=AUTH)
    assert r.status_code == 422
    body = r.json()
    assert "yellow_threshold_mm" in body["detail"]


def test_patch_rejects_visibility_ordering(client):
    """visible=400, missing on disk=1800; recently_missing=300. v must be < r."""
    r = client.post(
        "/config/update",
        json={"visibility_visible_seconds": 400},
        headers=AUTH,
    )
    assert r.status_code == 422


def test_patch_rejects_unknown_key(client):
    """Unknown keys are silently dropped by Pydantic, resulting in empty patch."""
    r = client.post("/config/update", json={"frobnicate_widget": 42}, headers=AUTH)
    # Empty patch → 400
    assert r.status_code == 400


def test_patch_rejects_empty_body(client):
    r = client.post("/config/update", json={}, headers=AUTH)
    assert r.status_code == 400


def test_patch_rejects_no_auth(client, monkeypatch):
    # Username is optional now; the real gate is source-IP / secret.
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"10.0.0.99"})
    r = client.post("/config/update", json={"green_threshold_mm": 35})
    assert r.status_code == 401


# ───────────────────────────────────────────────────────────────────────────
# Backup rotation
# ───────────────────────────────────────────────────────────────────────────

def test_backup_rotation_keeps_only_last_n(client):
    # Make 12 changes — only last 10 backups should remain
    for i in range(31, 43):
        r = client.post(
            "/config/update",
            json={"green_threshold_mm": i},
            headers=AUTH,
        )
        assert r.status_code == 200, f"PATCH {i} failed: {r.text}"
    backups = list(settings.BACKUP_DIR.glob("*.bak"))
    assert len(backups) == settings.BACKUP_KEEP_COUNT


# ───────────────────────────────────────────────────────────────────────────
# GET /config/backups
# ───────────────────────────────────────────────────────────────────────────

def test_list_backups_empty_initially(client):
    r = client.get("/config/backups", headers=AUTH)
    assert r.status_code == 200
    assert r.json()["backups"] == []


def test_list_backups_after_changes(client):
    client.post("/config/update", json={"green_threshold_mm": 35}, headers=AUTH)
    client.post("/config/update", json={"green_threshold_mm": 40}, headers=AUTH)
    r = client.get("/config/backups", headers=AUTH)
    items = r.json()["backups"]
    assert len(items) == 2
    # Newest first — filename timestamps sort chronologically
    assert items[0]["file"] > items[1]["file"]
    # Each entry has the expected fields
    for entry in items:
        assert {"file", "size_bytes", "created_iso"} <= set(entry)
        # created_iso should parse and be a real timestamp, not the source mtime
        assert entry["created_iso"] is not None
        assert entry["created_iso"].startswith("20")


# ───────────────────────────────────────────────────────────────────────────
# POST /config/rollback
# ───────────────────────────────────────────────────────────────────────────

def test_rollback_restores_previous(client):
    # Initial green: 30, yellow: 80. Change green to 50 (still < yellow).
    client.post("/config/update", json={"green_threshold_mm": 50}, headers=AUTH)
    backups = client.get("/config/backups", headers=AUTH).json()["backups"]
    backup_file = backups[0]["file"]

    # Roll back to the backup (which contains green=30)
    r = client.post(
        "/config/rollback",
        json={"backup_file": backup_file},
        headers=AUTH,
    )
    assert r.status_code == 200, r.text

    # Config should now be back to 30
    cur = client.get("/config", headers=AUTH).json()["config"]
    assert cur["green_threshold_mm"] == 30


def test_rollback_creates_pre_rollback_backup(client):
    client.post("/config/update", json={"green_threshold_mm": 50}, headers=AUTH)
    backups = client.get("/config/backups", headers=AUTH).json()["backups"]
    backup_file = backups[0]["file"]

    r = client.post(
        "/config/rollback",
        json={"backup_file": backup_file},
        headers=AUTH,
    )
    body = r.json()
    assert "pre_rollback_backup" in body
    # Now we should have 2 backups: the original + the pre-rollback one
    backups_after = client.get("/config/backups", headers=AUTH).json()["backups"]
    assert len(backups_after) == 2


def test_rollback_rejects_missing_file(client):
    r = client.post(
        "/config/rollback",
        json={"backup_file": "config.yaml.does-not-exist.bak"},
        headers=AUTH,
    )
    assert r.status_code == 404


def test_rollback_rejects_path_traversal(client):
    r = client.post(
        "/config/rollback",
        json={"backup_file": "../../etc/passwd"},
        headers=AUTH,
    )
    assert r.status_code == 422


def test_rollback_rejects_absolute_path(client):
    r = client.post(
        "/config/rollback",
        json={"backup_file": "/etc/passwd"},
        headers=AUTH,
    )
    assert r.status_code == 422
