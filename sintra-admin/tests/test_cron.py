"""
Phase 5 tests — schedule (cron interval) control.

All crontab reads/writes are mocked so the real crontab is never touched.
We simulate an in-memory crontab string and assert the right transformations.
"""

import sys
from pathlib import Path
from unittest.mock import patch
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from api import settings, cron_control


# A realistic starting crontab: the SINTRA line plus an unrelated job we must
# preserve across interval changes.
INITIAL_CRONTAB = (
    "*/5 * * * * flock -n /tmp/sintra.lock bash -c "
    "'cd /root/sintra-stability/etl && python3 sintra_pipeline.py "
    ">> /root/sintra-stability/logs/pipeline.log 2>&1'\n"
    "0 3 * * * /root/some-other-backup-job.sh\n"
)


@pytest.fixture(autouse=True)
def sandbox(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "BACKUP_DIR", tmp_path / "backups")
    (tmp_path / "backups").mkdir()
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"testclient", "127.0.0.1", "::1"})
    monkeypatch.setattr(settings, "INFLUX_ADMIN_TOKEN", "")

    # In-memory crontab the mocks read/write
    state = {"crontab": INITIAL_CRONTAB}

    def fake_read():
        return state["crontab"]

    def fake_write(content):
        state["crontab"] = content

    monkeypatch.setattr(cron_control, "_read_crontab", fake_read)
    monkeypatch.setattr(cron_control, "_write_crontab", fake_write)
    yield state


@pytest.fixture
def client():
    from fastapi.testclient import TestClient
    from api.main import app
    return TestClient(app)


AUTH = {"X-WEBAUTH-USER": "pradeep"}


# ───────────────────────────────────────────────────────────────────────────
# Detection
# ───────────────────────────────────────────────────────────────────────────

def test_get_current_interval_detects_5min(sandbox):
    result = cron_control.get_current_interval()
    assert result["interval"] == "5min"
    assert result["matched"] is True


def test_detect_15min():
    line = "*/15 * * * * flock -n /tmp/sintra.lock bash -c '... sintra_pipeline.py ...'"
    assert cron_control._detect_interval_from_line(line) == "15min"


def test_detect_1h():
    line = "0 * * * * flock ... sintra_pipeline.py ..."
    assert cron_control._detect_interval_from_line(line) == "1h"


def test_detect_1min_vs_30s():
    one_min = "* * * * * flock ... sintra_pipeline.py ..."
    thirty = "* * * * * (flock ... sintra_pipeline.py ... ; sleep 30 ; flock ...)"
    assert cron_control._detect_interval_from_line(one_min) == "1min"
    assert cron_control._detect_interval_from_line(thirty) == "30s"


# ───────────────────────────────────────────────────────────────────────────
# GET /schedule
# ───────────────────────────────────────────────────────────────────────────

def test_get_schedule_requires_auth(client, monkeypatch):
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"10.0.0.99"})
    assert client.get("/schedule").status_code == 401


def test_get_schedule_returns_current_and_options(client):
    r = client.get("/schedule", headers=AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["current"]["interval"] == "5min"
    assert set(body["options"]) == set(settings.VALID_INTERVALS)
    assert "30s" in body["below_runtime"]
    assert "1min" in body["below_runtime"]


# ───────────────────────────────────────────────────────────────────────────
# POST /schedule
# ───────────────────────────────────────────────────────────────────────────

def test_set_interval_to_15min(client, sandbox):
    r = client.post("/schedule", json={"interval": "15min"}, headers=AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["applied"] is True
    assert body["interval"] == "15min"
    assert body["warning"] is None
    # The crontab now has the 15min schedule
    assert "*/15 * * * *" in sandbox["crontab"]


def test_set_interval_preserves_other_cron_jobs(client, sandbox):
    client.post("/schedule", json={"interval": "1h"}, headers=AUTH)
    # The unrelated backup job must still be there
    assert "/root/some-other-backup-job.sh" in sandbox["crontab"]
    # And there must be exactly one SINTRA line
    sintra_lines = [
        ln for ln in sandbox["crontab"].splitlines()
        if "sintra_pipeline.py" in ln
    ]
    assert len(sintra_lines) == 1


def test_set_sub_runtime_interval_returns_warning(client):
    r = client.post("/schedule", json={"interval": "30s"}, headers=AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["applied"] is True
    assert body["warning"] is not None
    assert "queue" in body["warning"].lower()
    assert "226" in body["warning"]  # mentions the real run time


def test_set_1min_also_warns(client):
    r = client.post("/schedule", json={"interval": "1min"}, headers=AUTH)
    assert r.json()["warning"] is not None


def test_set_5min_no_warning(client):
    r = client.post("/schedule", json={"interval": "5min"}, headers=AUTH)
    assert r.json()["warning"] is None


def test_set_invalid_interval_rejected(client, sandbox):
    before = sandbox["crontab"]
    r = client.post("/schedule", json={"interval": "3min"}, headers=AUTH)
    assert r.status_code == 422
    # Crontab unchanged
    assert sandbox["crontab"] == before


def test_set_interval_requires_auth(client, monkeypatch):
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"10.0.0.99"})
    assert client.post("/schedule", json={"interval": "5min"}).status_code == 401


def test_set_interval_creates_backup(client, sandbox):
    client.post("/schedule", json={"interval": "15min"}, headers=AUTH)
    backups = list(settings.BACKUP_DIR.glob("crontab.*.bak"))
    assert len(backups) == 1
    # Backup holds the PREVIOUS (5min) schedule
    assert "*/5 * * * *" in backups[0].read_text()


def test_switch_30s_then_back_to_5min(client, sandbox):
    # 30s sets the double-run wrapper
    client.post("/schedule", json={"interval": "30s"}, headers=AUTH)
    assert "sleep 30" in sandbox["crontab"]
    # Switching to 5min removes it cleanly
    client.post("/schedule", json={"interval": "5min"}, headers=AUTH)
    assert "sleep 30" not in sandbox["crontab"]
    assert "*/5 * * * *" in sandbox["crontab"]
    # Still exactly one SINTRA line
    sintra_lines = [
        ln for ln in sandbox["crontab"].splitlines()
        if "sintra_pipeline.py" in ln
    ]
    assert len(sintra_lines) == 1
