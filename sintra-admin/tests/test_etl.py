"""
Phase 4 tests — ETL trigger + status.

We mock subprocess + flock so tests never actually launch the 80s pipeline.
Focus: concurrency rules (one run at a time, flock awareness), status shape,
auth, and audit integration.
"""

import sys
import time
from pathlib import Path
from unittest.mock import patch, MagicMock
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from api import settings, etl_control


@pytest.fixture(autouse=True)
def sandbox(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "PIPELINE_SCRIPT", tmp_path / "sintra_pipeline.py")
    monkeypatch.setattr(settings, "PIPELINE_DIR", tmp_path)
    monkeypatch.setattr(settings, "PIPELINE_LOG", tmp_path / "pipeline.log")
    monkeypatch.setattr(settings, "PIPELINE_LOCK", tmp_path / "sintra.lock")
    monkeypatch.setattr(settings, "PIPELINE_LAST_RUN", tmp_path / "last_run.txt")
    monkeypatch.setattr(settings, "INFLUX_ADMIN_TOKEN", "")
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"testclient", "127.0.0.1", "::1"})
    (tmp_path / "sintra_pipeline.py").write_text("# fake")
    (tmp_path / "pipeline.log").write_text("")
    # Reset run state between tests
    with etl_control._lock:
        etl_control._run_state.update({
            "running": False, "trigger": None, "user": None,
            "started_at": None, "finished_at": None, "duration_seconds": None,
            "exit_code": None, "error_msg": "", "pid": None,
        })
    yield


@pytest.fixture
def client():
    from fastapi.testclient import TestClient
    from api.main import app
    return TestClient(app)


AUTH = {"X-WEBAUTH-USER": "pradeep"}


# ───────────────────────────────────────────────────────────────────────────
# Auth
# ───────────────────────────────────────────────────────────────────────────

def test_run_requires_auth(client, monkeypatch):
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"10.0.0.99"})
    r = client.post("/etl/run")
    assert r.status_code == 401


def test_status_requires_auth(client, monkeypatch):
    monkeypatch.setattr(settings, "ALLOWED_SOURCE_IPS", {"10.0.0.99"})
    r = client.get("/etl/status")
    assert r.status_code == 401


# ───────────────────────────────────────────────────────────────────────────
# Status shape
# ───────────────────────────────────────────────────────────────────────────

def test_status_shape_when_idle(client):
    r = client.get("/etl/status", headers=AUTH)
    assert r.status_code == 200
    body = r.json()
    assert body["currently_running"] is False
    assert "pipeline_cursor" in body
    assert "healthy" in body


def test_status_reads_cursor(client):
    # Write a recent cursor → should report healthy
    settings.PIPELINE_LAST_RUN.write_text(str(time.time()))
    r = client.get("/etl/status", headers=AUTH)
    body = r.json()
    assert body["pipeline_cursor"] is not None
    assert body["healthy"] is True  # cursor is fresh
    assert body["cursor_age_seconds"] < 60


def test_status_stale_cursor_unhealthy(client):
    # Cursor 30 minutes old → unhealthy
    settings.PIPELINE_LAST_RUN.write_text(str(time.time() - 1800))
    r = client.get("/etl/status", headers=AUTH)
    body = r.json()
    assert body["healthy"] is False


# ───────────────────────────────────────────────────────────────────────────
# Trigger — flock awareness
# ───────────────────────────────────────────────────────────────────────────

def test_run_refused_when_flock_held(client):
    """If the cron flock is held, manual run is refused with 409."""
    with patch.object(etl_control, "_flock_held", return_value=True):
        r = client.post("/etl/run", headers=AUTH)
    assert r.status_code == 409
    assert "running" in r.json()["detail"].lower()


def test_run_refused_when_already_running(client):
    """If a manual run is in progress, a second is refused."""
    with etl_control._lock:
        etl_control._run_state["running"] = True
    r = client.post("/etl/run", headers=AUTH)
    assert r.status_code == 409


# ───────────────────────────────────────────────────────────────────────────
# Trigger — successful launch (mocked subprocess)
# ───────────────────────────────────────────────────────────────────────────

def test_run_launches_when_free(client):
    """Happy path: flock free, no run in progress → launch accepted."""
    fake_proc = MagicMock()
    fake_proc.pid = 12345
    fake_proc.wait.return_value = 0  # exit 0 = success

    with patch.object(etl_control, "_flock_held", return_value=False), \
         patch("api.etl_control.subprocess.Popen", return_value=fake_proc):
        r = client.post("/etl/run", headers=AUTH)
        assert r.status_code == 200
        body = r.json()
        assert body["started"] is True
        assert body["trigger"] == "manual"

        # Wait for the background thread to finish
        for _ in range(50):
            if not etl_control.is_running():
                break
            time.sleep(0.05)

    # After completion, status should reflect the finished run
    state = etl_control.get_state()
    assert state["running"] is False
    assert state["exit_code"] == 0


def test_force_run_adds_force_flag(client):
    """force=true should pass --force to the pipeline."""
    fake_proc = MagicMock()
    fake_proc.pid = 222
    fake_proc.wait.return_value = 0

    captured_cmd = {}

    def capture_popen(cmd, **kwargs):
        captured_cmd["cmd"] = cmd
        return fake_proc

    with patch.object(etl_control, "_flock_held", return_value=False), \
         patch("api.etl_control.subprocess.Popen", side_effect=capture_popen):
        r = client.post("/etl/run?force=true", headers=AUTH)
        assert r.status_code == 200
        assert r.json()["trigger"] == "force"

        for _ in range(50):
            if not etl_control.is_running():
                break
            time.sleep(0.05)

    assert "--force" in captured_cmd["cmd"]


def test_failed_run_records_exit_code(client):
    """Non-zero exit is captured in state."""
    fake_proc = MagicMock()
    fake_proc.pid = 333
    fake_proc.wait.return_value = 2  # failure

    with patch.object(etl_control, "_flock_held", return_value=False), \
         patch("api.etl_control.subprocess.Popen", return_value=fake_proc):
        client.post("/etl/run", headers=AUTH)
        for _ in range(50):
            if not etl_control.is_running():
                break
            time.sleep(0.05)

    state = etl_control.get_state()
    assert state["exit_code"] == 2


def test_hung_run_is_killed_on_timeout(client, monkeypatch):
    """A run that exceeds ETL_MAX_RUNTIME_SECONDS is terminated."""
    # Make the timeout tiny so the test is fast
    monkeypatch.setattr(settings, "ETL_MAX_RUNTIME_SECONDS", 1)

    import subprocess as _sp

    fake_proc = MagicMock()
    fake_proc.pid = 444
    # First wait() (the main one) raises TimeoutExpired; subsequent waits
    # (inside the killer) return a signal exit code.
    fake_proc.wait.side_effect = [
        _sp.TimeoutExpired(cmd="x", timeout=1),  # main wait times out
        -15,                                      # after SIGTERM, process dies
    ]

    killed = {"called": False}

    def fake_killpg(pgid, sig):
        killed["called"] = True

    with patch.object(etl_control, "_flock_held", return_value=False), \
         patch("api.etl_control.subprocess.Popen", return_value=fake_proc), \
         patch("os.killpg", side_effect=fake_killpg):
        client.post("/etl/run", headers=AUTH)
        for _ in range(100):
            if not etl_control.is_running():
                break
            time.sleep(0.05)

    state = etl_control.get_state()
    assert killed["called"] is True              # kill was attempted
    assert state["exit_code"] == -15             # recorded the signal exit
    assert "exceeded" in state["error_msg"].lower()  # timeout message recorded
