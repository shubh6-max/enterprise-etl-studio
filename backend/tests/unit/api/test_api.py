"""HTTP API: health, LLM providers, connections."""

import json
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from etl_studio.api.app import create_app
from etl_studio.config import Settings

VALID: dict[str, Any] = {
    "name": "local",
    "kind": "sqlserver",
    "config": {
        "dsn_env": "ETL_SQLSERVER_DSN",
        "target_database": "ETL_STUDIO",
        "source_databases": ["SalesDemo"],
    },
}


@pytest.fixture
def client(tmp_path: Path) -> Iterator[TestClient]:
    settings = Settings(  # type: ignore[call-arg]
        _env_file=None,
        app_db_url=f"sqlite:///{(tmp_path / 'app.db').as_posix()}",
        acting_user="local-user",
        groq_api_key=None,
        groq_model=None,
    )
    with TestClient(create_app(settings)) as c:  # `with` runs startup (migrations)
        yield c


def raise_(exc: Exception) -> Any:
    def _raise(*_: object, **__: object) -> None:
        raise exc

    return _raise


def test_health(client: TestClient) -> None:
    assert client.get("/health").json() == {"status": "ok"}


def test_providers_endpoint_lists_missing(client: TestClient) -> None:
    body = {p["name"]: p for p in client.get("/llm/providers").json()}
    assert body["groq"]["configured"] is False and "ETL_GROQ_API_KEY" in body["groq"]["missing"]
    assert body["azure_openai"]["label"] == "Azure OpenAI"


def test_create_and_list_connection_records_acting_user(client: TestClient) -> None:
    r = client.post("/connections", json=VALID, headers={"X-Acting-User": "shubham"})
    assert r.status_code == 201 and r.json()["created_by"] == "shubham"
    assert r.json()["send_sample_rows"] is True
    assert r.json()["config"]["target_schema"] == "etl"  # defaults filled in and stored
    assert [c["name"] for c in client.get("/connections").json()] == [VALID["name"]]


def test_acting_user_defaults_to_setting(client: TestClient) -> None:
    r = client.post("/connections", json=VALID, headers={"X-Acting-User": "  "})
    assert r.json()["created_by"] == "local-user"


def test_created_at_carries_utc_offset(client: TestClient) -> None:
    created = client.post("/connections", json=VALID).json()["created_at"]
    listed = client.get("/connections").json()[0]["created_at"]
    for value in (created, listed):
        parsed = datetime.fromisoformat(value)
        assert parsed.utcoffset() is not None and parsed.utcoffset().total_seconds() == 0


def test_duplicate_connection_name_409(client: TestClient) -> None:
    assert client.post("/connections", json=VALID).status_code == 201
    r = client.post("/connections", json=VALID)
    assert r.status_code == 409
    assert r.json() == {"detail": "A connection with this name already exists."}


def test_dsn_value_instead_of_env_name_422(client: TestClient) -> None:
    bad = {**VALID, "config": {**VALID["config"], "dsn_env": "Server=x;PWD=y"}}
    r = client.post("/connections", json=bad)
    assert r.status_code == 422 and "environment variable" in r.text and "PWD=y" not in r.text
    assert "Enter the name of an environment variable, not the connection string itself." in r.text


def test_scratch_equal_to_target_schema_is_422_not_500(client: TestClient) -> None:
    same = {**VALID, "config": {**VALID["config"], "target_schema": "scratch"}}
    r = client.post("/connections", json=same)
    assert r.status_code == 422 and "scratch schema must be different" in r.text
    cid = client.post("/connections", json=VALID).json()["id"]
    r = client.patch(f"/connections/{cid}", json={"config": same["config"]})
    assert r.status_code == 422


def test_validation_errors_never_echo_input(client: TestClient) -> None:
    bad = {**VALID, "config": {**VALID["config"], "target_database": {"pwd": "hunter2"}}}
    r = client.post("/connections", json=bad)
    assert r.status_code == 422 and "hunter2" not in r.text


def test_patch_toggles_sample_rows(client: TestClient) -> None:
    cid = client.post("/connections", json=VALID).json()["id"]
    r = client.patch(f"/connections/{cid}", json={"send_sample_rows": False})
    assert r.status_code == 200 and r.json()["send_sample_rows"] is False
    assert r.json()["name"] == "local"  # untouched fields stay
    assert client.get("/connections").json()[0]["send_sample_rows"] is False


def test_patch_rename_to_existing_name_409(client: TestClient) -> None:
    client.post("/connections", json=VALID)
    cid = client.post("/connections", json={**VALID, "name": "other"}).json()["id"]
    r = client.patch(f"/connections/{cid}", json={"name": "local"})
    assert r.status_code == 409


def test_patch_null_field_422(client: TestClient) -> None:
    cid = client.post("/connections", json=VALID).json()["id"]
    assert client.patch(f"/connections/{cid}", json={"name": None}).status_code == 422


def test_patch_unknown_connection_404(client: TestClient) -> None:
    r = client.patch("/connections/nope", json={"send_sample_rows": False})
    assert r.status_code == 404 and r.json() == {"detail": "Connection not found."}


def test_unknown_connection_404(client: TestClient) -> None:
    r = client.post("/connections/nope/test")
    assert r.status_code == 404 and r.json() == {"detail": "Connection not found."}


def test_connection_test_missing_env_var(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ETL_SQLSERVER_DSN", raising=False)
    cid = client.post("/connections", json=VALID).json()["id"]
    body = client.post(f"/connections/{cid}/test").json()
    assert body["ok"] is False and "ETL_SQLSERVER_DSN" in body["message"]
    assert body["server_version"] is None


def test_connection_test_endpoint_hides_secrets(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETL_SQLSERVER_DSN", "Server=x;UID=u;PWD=hunter2")
    monkeypatch.setattr("pyodbc.connect", raise_(Exception("Login failed. Server=x;PWD=hunter2")))
    cid = client.post("/connections", json=VALID).json()["id"]
    body = client.post(f"/connections/{cid}/test").json()
    assert body["ok"] is False and "hunter2" not in json.dumps(body)


def test_startup_migrates_database(tmp_path: Path) -> None:
    db = tmp_path / "fresh.db"
    settings = Settings(_env_file=None, app_db_url=f"sqlite:///{db.as_posix()}")  # type: ignore[call-arg]
    with TestClient(create_app(settings)) as c:
        assert c.get("/connections").json() == []
    assert db.exists()
