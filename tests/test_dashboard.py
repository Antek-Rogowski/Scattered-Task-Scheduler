from __future__ import annotations

from fastapi.testclient import TestClient

from dashboard.app import create_app
from scheduler.storage import SharedDir


def client(shared: SharedDir) -> TestClient:
    return TestClient(create_app(shared.root))


def test_index_and_state(shared: SharedDir) -> None:
    c = client(shared)
    assert "Scattered" in c.get("/").text
    state = c.get("/api/state").json()
    assert state["totals"] == {"nodes_alive": 0, "queued": 0, "running": 0, "done": 0, "failed": 0, "takeovers": 0}


def test_submit_job_appears_in_queue(shared: SharedDir) -> None:
    c = client(shared)
    res = c.post("/api/jobs", json={"command": "echo hi", "priority": 7, "count": 3, "name": "web"})
    assert res.status_code == 201 and len(res.json()["job_ids"]) == 3
    state = c.get("/api/state").json()
    assert state["totals"]["queued"] == 3
    assert {j["priority"] for j in state["queue"]} == {7}


def test_submit_rejects_invalid(shared: SharedDir) -> None:
    c = client(shared)
    assert c.post("/api/jobs", json={"command": "x", "priority": 99}).status_code == 422
    assert c.post("/api/jobs", json={"command": ""}).status_code == 422


def test_demo_jobs(shared: SharedDir) -> None:
    assert len(client(shared).post("/api/demo?count=5").json()["job_ids"]) == 5
    assert len(shared.list_queue()) == 5


def test_log_endpoint_blocks_path_traversal(shared: SharedDir) -> None:
    c = client(shared)
    (shared.root / "secret.log").write_text("top secret")
    assert c.get("/api/jobs/..%2Fsecret/log").status_code in (400, 404)
    assert c.get("/api/jobs/missing/log").status_code == 404
    shared.log_path("job-1").write_text("hello log")
    assert c.get("/api/jobs/job-1/log").text == "hello log"
