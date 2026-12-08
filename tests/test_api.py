from pathlib import Path

from fastapi.testclient import TestClient

from kvstore.api import create_app


def test_http_crud_and_validation():
    with TestClient(create_app(None)) as client:
        assert client.get("/health").json()["mode"] == "standalone"
        assert client.get("/kv/user:42").status_code == 404
        result = client.put("/kv/user:42", json={"value": "Riya"})
        assert result.status_code == 200
        assert result.json()["value"] == "Riya"
        assert client.get("/kv/user:42").json()["value"] == "Riya"
        assert client.put("/kv/null", json={"value": None}).status_code == 200
        assert client.get("/kv/null").status_code == 200
        assert client.put("/kv/invalid", json={}).status_code == 422
        assert client.put("/kv/oversized", json={"value": "x" * (1024 * 1024)}).status_code == 422
        assert client.delete("/kv/user:42").json()["deleted"]
        assert client.delete("/kv/user:42").status_code == 200
        assert client.get("/kv/user:42").status_code == 404


def test_http_restart_replays_wal(tmp_path: Path):
    with TestClient(create_app(tmp_path)) as client:
        client.put("/kv/persist", json={"value": [1, 2, 3]}).raise_for_status()
    with TestClient(create_app(tmp_path)) as client:
        assert client.get("/kv/persist").json()["value"] == [1, 2, 3]


def test_automatic_snapshots(tmp_path: Path):
    import time

    with TestClient(create_app(tmp_path, snapshot_interval=0.02)) as client:
        client.put("/kv/snapshot", json={"value": 42}).raise_for_status()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            snapshot = tmp_path / "snapshot.json"
            if snapshot.exists() and b"snapshot" in snapshot.read_bytes():
                break
            time.sleep(0.01)
        else:
            raise AssertionError("Periodic snapshot was not written")
    with TestClient(create_app(tmp_path)) as client:
        assert client.get("/kv/snapshot").json()["value"] == 42