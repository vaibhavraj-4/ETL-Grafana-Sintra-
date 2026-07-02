"""
Phase 3 tests — audit logging.

Key principle under test: audit writes must NEVER break the operation they
record. With no INFLUX_ADMIN_TOKEN configured (the test default), audit
calls return False but config operations still succeed.
"""

import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from api import settings, audit


SAMPLE_CONFIG = """\
green_threshold_mm: 30
yellow_threshold_mm: 80
weight_jitter: 1.25
weight_jump: 10.0
weight_gap: 1.30
visibility_visible_seconds: 60
visibility_recently_missing_seconds: 300
visibility_missing_seconds: 1800
"""


@pytest.fixture(autouse=True)
def sandbox(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(SAMPLE_CONFIG)
    backup_dir = tmp_path / "backups"
    backup_dir.mkdir()
    monkeypatch.setattr(settings, "PIPELINE_CONFIG", config_path)
    monkeypatch.setattr(settings, "BACKUP_DIR", backup_dir)
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"testclient", "127.0.0.1", "::1"})
    # No token — audit should degrade gracefully
    monkeypatch.setattr(settings, "INFLUX_ADMIN_TOKEN", "")
    # Reset the cached write API so each test starts clean
    monkeypatch.setattr(audit, "_write_api", None)
    monkeypatch.setattr(audit, "_client", None)
    yield


@pytest.fixture
def client():
    from fastapi.testclient import TestClient
    from api.main import app
    return TestClient(app)


AUTH = {"X-WEBAUTH-USER": "pradeep"}


# ───────────────────────────────────────────────────────────────────────────
# Audit degrades gracefully without InfluxDB
# ───────────────────────────────────────────────────────────────────────────

def test_write_audit_returns_false_without_token():
    """No token configured → write_audit returns False, doesn't raise."""
    result = audit.write_audit(
        user="pradeep", action="config_update", parameter="green_threshold_mm",
        old_value=30, new_value=35,
    )
    assert result is False


def test_read_audit_returns_empty_without_token():
    """No token → read_audit returns empty list, doesn't raise."""
    assert audit.read_audit(limit=10) == []


def test_patch_still_works_when_audit_unavailable(client):
    """The critical test: config change succeeds even though audit can't write."""
    r = client.post("/config/update", json={"green_threshold_mm": 35}, headers=AUTH)
    assert r.status_code == 200
    assert r.json()["applied"] is True
    # The change actually landed
    assert settings.PIPELINE_CONFIG.read_text().count("green_threshold_mm: 35") == 1


def test_rollback_still_works_when_audit_unavailable(client):
    client.post("/config/update", json={"green_threshold_mm": 50}, headers=AUTH)
    backups = client.get("/config/backups", headers=AUTH).json()["backups"]
    r = client.post(
        "/config/rollback",
        json={"backup_file": backups[0]["file"]},
        headers=AUTH,
    )
    assert r.status_code == 200


# ───────────────────────────────────────────────────────────────────────────
# GET /audit endpoint
# ───────────────────────────────────────────────────────────────────────────

def test_get_audit_requires_auth(client, monkeypatch):
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"10.0.0.99"})
    r = client.get("/audit")
    assert r.status_code == 401


def test_get_audit_returns_empty_without_influx(client):
    r = client.get("/audit", headers=AUTH)
    assert r.status_code == 200
    assert r.json() == {"count": 0, "audit": []}


def test_get_audit_respects_limit_bounds(client):
    # limit too high → 422
    r = client.get("/audit?limit=9999", headers=AUTH)
    assert r.status_code == 422
    # limit too low → 422
    r = client.get("/audit?limit=0", headers=AUTH)
    assert r.status_code == 422
    # valid limit → 200
    r = client.get("/audit?limit=10", headers=AUTH)
    assert r.status_code == 200


# ───────────────────────────────────────────────────────────────────────────
# Audit line-protocol escaping
# ───────────────────────────────────────────────────────────────────────────

def test_escape_tag_handles_special_chars():
    assert audit._escape_tag("a,b") == "a\\,b"
    assert audit._escape_tag("a b") == "a\\ b"
    assert audit._escape_tag("a=b") == "a\\=b"
    assert audit._escape_tag("plain") == "plain"
