"""The HTTP API (task 06.01 §8): health, auth, investigations, the 501 stubs, metrics, schemas and
the OpenAPI drift check."""

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from aiops.api.app import create_app
from aiops.api.openapi import OPENAPI_FILE, render
from aiops.api.schemas import InvestigationRequest, InvestigationResult
from aiops.core.config import Settings
from aiops.db.store import MemoryInvestigationStore

KEY = "test-service-key"
AUTH = {"Authorization": f"Bearer {KEY}"}


@pytest.fixture
def client() -> TestClient:
    settings = Settings.load({"FF_AI_SERVICE_KEY": KEY})
    return TestClient(create_app(settings, store=MemoryInvestigationStore()))


def _error(resp_json: dict[str, object], code: str) -> None:
    err = resp_json["error"]
    assert isinstance(err, dict)
    assert err["code"] == code
    assert err["request_id"]
    assert isinstance(err["details"], list)


def test_health_needs_no_auth(client: TestClient) -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").status_code == 200


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}, {"Authorization": KEY}])
def test_api_requires_the_service_key(client: TestClient, headers: dict[str, str]) -> None:
    resp = client.get("/ai/v1/investigations", headers=headers)
    assert resp.status_code == 401
    _error(resp.json(), "UNAUTHENTICATED")


def test_without_a_configured_key_everything_is_refused() -> None:
    c = TestClient(create_app(Settings.load({}), store=MemoryInvestigationStore()))
    assert c.get("/ai/v1/investigations", headers=AUTH).status_code == 401


def test_investigations_are_persisted_and_idempotent_by_id(client: TestClient) -> None:
    body = {
        "investigation_id": "inv_abc",
        "question": "Why did run_1 fail?",
        "run_id": "run_1",
        "requested_by": "worker",
    }
    first = client.post("/ai/v1/investigations", json=body, headers=AUTH)
    assert first.status_code == 202
    assert first.json() == {"investigation_id": "inv_abc", "status": "pending"}
    again = client.post("/ai/v1/investigations", json={**body, "question": "different"}, headers=AUTH)
    assert again.status_code == 202
    got = client.get("/ai/v1/investigations/inv_abc", headers=AUTH)
    assert got.status_code == 200
    assert got.json()["request"]["question"] == "Why did run_1 fail?"
    assert got.json()["status"] == "pending"
    listed = client.get("/ai/v1/investigations?limit=5", headers=AUTH).json()
    assert [i["investigation_id"] for i in listed["items"]] == ["inv_abc"]


def test_an_investigation_id_is_generated_when_absent(client: TestClient) -> None:
    resp = client.post("/ai/v1/investigations", json={"question": "Lag?", "requested_by": "ui"}, headers=AUTH)
    assert resp.status_code == 202
    assert resp.json()["investigation_id"].startswith("inv_")


@pytest.mark.parametrize(
    "body",
    [
        {"question": "", "requested_by": "ui"},
        {"requested_by": "ui"},
        {"question": "x"},
        {"question": "x", "requested_by": "ui", "investigation_id": "bad id!"},
    ],
)
def test_invalid_requests_are_400(client: TestClient, body: dict[str, object]) -> None:
    resp = client.post("/ai/v1/investigations", json=body, headers=AUTH)
    assert resp.status_code == 400
    _error(resp.json(), "INVALID_ARGUMENT")


def test_unknown_investigation_is_404(client: TestClient) -> None:
    resp = client.get("/ai/v1/investigations/inv_none", headers=AUTH)
    assert resp.status_code == 404
    _error(resp.json(), "NOT_FOUND")


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/ai/v1/knowledge/ingest"),
        ("GET", "/ai/v1/knowledge/search?q=lag"),
        ("POST", "/ai/v1/knowledge/reindex"),
    ],
)
def test_unimplemented_endpoints_answer_501(client: TestClient, method: str, path: str) -> None:
    resp = client.request(method, path, json={"paths": ["docs/runbooks"]} if method == "POST" else None, headers=AUTH)
    assert resp.status_code == 501
    _error(resp.json(), "NOT_IMPLEMENTED")


def test_request_id_is_echoed_and_metrics_use_route_templates(client: TestClient) -> None:
    resp = client.get("/ai/v1/investigations/inv_x", headers={**AUTH, "X-Request-ID": "req_given"})
    assert resp.headers["X-Request-ID"] == "req_given"
    assert resp.json()["error"]["request_id"] == "req_given"
    text = client.get("/metrics").text
    assert 'route="/ai/v1/investigations/{investigation_id}"' in text
    assert "inv_x" not in text


class _BrokenStore(MemoryInvestigationStore):
    async def list(self, limit: int) -> list:  # type: ignore[type-arg]
        raise OSError("connection refused (internal detail)")


def test_an_unexpected_error_is_a_500_envelope_with_the_request_id() -> None:
    c = TestClient(create_app(Settings.load({"FF_AI_SERVICE_KEY": KEY}), store=_BrokenStore()))
    resp = c.get("/ai/v1/investigations", headers={**AUTH, "X-Request-ID": "req_boom"})
    assert resp.status_code == 500
    assert resp.headers["X-Request-ID"] == "req_boom"
    _error(resp.json(), "INTERNAL")
    assert "connection refused" not in resp.text  # internals never reach the client
    assert 'route="/ai/v1/investigations",status="500"' in c.get("/metrics").text


def test_unknown_methods_do_not_add_metric_series(client: TestClient) -> None:
    client.request("FOO1", "/healthz")
    text = client.get("/metrics").text
    assert "FOO1" not in text
    assert 'method="other"' in text


def test_schemas_round_trip_and_export_json_schema() -> None:
    req = InvestigationRequest(question="Why?", requested_by="ui", run_id="run_1", context={"queue": "default"})
    assert InvestigationRequest.model_validate_json(req.model_dump_json()) == req
    result = InvestigationResult.model_validate(
        {
            "status": "insufficient_evidence",
            "summary": "No telemetry for the window.",
            "evidence": [
                {
                    "ref_id": "e1",
                    "tool": "get_run",
                    "params": {"run_id": "run_1"},
                    "retrieved_at": "2026-12-06T10:00:00Z",
                    "excerpt_hash": "ab",
                }
            ],
            "observed_facts": [{"statement": "run_1 failed", "source": "get_run", "evidence_ref": "e1"}],
            "proposals": [
                {
                    "action_type": "retry_task",
                    "params": {"task_id": "t1"},
                    "risk": "low",
                    "rationale": "transient",
                    "requires_approval": True,
                }
            ],
        }
    )
    assert InvestigationResult.model_validate_json(result.model_dump_json()) == result
    for model in (InvestigationRequest, InvestigationResult):
        schema = model.model_json_schema()
        assert schema["type"] == "object"
        assert schema["properties"]


def test_openapi_has_not_drifted(client: TestClient) -> None:
    committed = Path(__file__).resolve().parents[3] / OPENAPI_FILE
    assert committed.is_file(), f"{OPENAPI_FILE} is missing: run make ai-openapi"
    assert json.loads(committed.read_text()) == json.loads(render(client.app)), (
        "OpenAPI drifted: run make ai-openapi and commit"
    )
