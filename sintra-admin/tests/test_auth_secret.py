"""
Tests for the shared-secret auth layer (Option 2 — API reachable from Silva).

Verifies:
  - When ADMIN_SHARED_SECRET is empty → secret check skipped (loopback dev).
  - When set → requests without it, or with a wrong one, are rejected.
  - Correct secret + valid header + allowed IP → success.
"""

import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from api import settings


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


@pytest.fixture
def sandbox(tmp_path, monkeypatch):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(SAMPLE_CONFIG)
    (tmp_path / "backups").mkdir()
    monkeypatch.setattr(settings, "PIPELINE_CONFIG", cfg)
    monkeypatch.setattr(settings, "BACKUP_DIR", tmp_path / "backups")
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"testclient", "127.0.0.1", "::1"})
    monkeypatch.setattr(settings, "INFLUX_ADMIN_TOKEN", "")
    yield monkeypatch


@pytest.fixture
def client():
    from fastapi.testclient import TestClient
    from api.main import app
    return TestClient(app)


USER = {"X-WEBAUTH-USER": "pradeep"}
SECRET = "test-secret-abc123"


# ───────────────────────────────────────────────────────────────────────────
# Secret disabled (empty) — loopback-only mode
# ───────────────────────────────────────────────────────────────────────────

def test_no_secret_configured_skips_check(sandbox, client):
    """Empty ADMIN_SHARED_SECRET → requests work with just the user header."""
    sandbox.setattr(settings, "ADMIN_SHARED_SECRET", "")
    r = client.get("/config/editable", headers=USER)
    assert r.status_code == 200


# ───────────────────────────────────────────────────────────────────────────
# Secret enabled
# ───────────────────────────────────────────────────────────────────────────

def test_secret_required_when_set(sandbox, client):
    """Secret configured but not provided → 401."""
    sandbox.setattr(settings, "ADMIN_SHARED_SECRET", SECRET)
    r = client.get("/config/editable", headers=USER)  # no secret header
    assert r.status_code == 401
    assert "secret" in r.json()["detail"].lower()


def test_wrong_secret_rejected(sandbox, client):
    sandbox.setattr(settings, "ADMIN_SHARED_SECRET", SECRET)
    r = client.get(
        "/config/editable",
        headers={**USER, "X-Admin-Secret": "wrong-secret"},
    )
    assert r.status_code == 401


def test_correct_secret_accepted(sandbox, client):
    sandbox.setattr(settings, "ADMIN_SHARED_SECRET", SECRET)
    r = client.get(
        "/config/editable",
        headers={**USER, "X-Admin-Secret": SECRET},
    )
    assert r.status_code == 200


def test_secret_with_correct_value_no_username_succeeds(sandbox, client):
    """Correct secret + no username → succeeds, attributed to default actor.

    Username is optional (we dropped auth-proxy); access is gated by the
    secret + source-IP, not the username. A missing username just means the
    audit log records the default actor.
    """
    sandbox.setattr(settings, "ADMIN_SHARED_SECRET", SECRET)
    r = client.get(
        "/config/editable",
        headers={"X-Admin-Secret": SECRET},  # no username header
    )
    assert r.status_code == 200


def test_health_endpoint_no_secret_needed(sandbox, client):
    """The public /health endpoint never requires the secret (no auth at all)."""
    sandbox.setattr(settings, "ADMIN_SHARED_SECRET", SECRET)
    r = client.get("/health")  # no secret, no user
    assert r.status_code == 200


def test_admin_user_header_used_as_actor(sandbox, client):
    """X-Admin-User (non-reserved) is accepted as the audit actor label."""
    sandbox.setattr(settings, "ADMIN_SHARED_SECRET", SECRET)
    r = client.post(
        "/config/update",
        json={"green_threshold_mm": 31},
        headers={"X-Admin-Secret": SECRET, "X-Admin-User": "alice"},
    )
    assert r.status_code == 200
    assert r.json()["user"] == "alice"


def test_default_actor_when_no_username(sandbox, client):
    """No username header → audit actor defaults to 'grafana'."""
    sandbox.setattr(settings, "ADMIN_SHARED_SECRET", SECRET)
    r = client.post(
        "/config/update",
        json={"green_threshold_mm": 32},
        headers={"X-Admin-Secret": SECRET},
    )
    assert r.status_code == 200
    assert r.json()["user"] == "grafana"
