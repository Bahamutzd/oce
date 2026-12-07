"""公开端点与鉴权。"""

import pytest

INVALID = {
    "type": "invalid_request_error",
    "param": None,
    "code": "invalid_api_key",
}

DATA_ENDPOINTS = [
    ("POST", "/find-missing", {"mem_object_names": []}),
    ("POST", "/batch-upload", {"blobs": []}),
    ("POST", "/checkpoint-blobs", {"blobs": {}}),
    ("POST", "/agents/blob-status", {"blobs": {}}),
    ("POST", "/agents/codebase-retrieval", {"information_request": "x", "blobs": {"added_blobs": ["a"]}}),
]
ADMIN_ENDPOINTS = [
    ("GET", "/admin/credentials", None),
    ("GET", "/admin/queue", None),
    ("GET", "/admin/stats", None),
    ("GET", "/admin/reports/storage", None),
]


def assert_401(r):
    assert r.status_code == 401, r.text
    err = r.json()["detail"]["error"]
    assert isinstance(err["message"], str) and err["message"]
    for k, v in INVALID.items():
        assert err[k] == v


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_version(client):
    r = client.get("/version")
    assert r.status_code == 200
    body = r.json()
    assert body["name"] == "oce"
    assert isinstance(body["version"], str) and body["version"]


def test_public_endpoints_need_no_auth(client):
    assert client.get("/health").status_code == 200
    assert client.get("/version").status_code == 200


@pytest.mark.parametrize("method,path,body", DATA_ENDPOINTS + ADMIN_ENDPOINTS)
def test_missing_authorization(client, method, path, body):
    assert_401(client.request(method, path, json=body))


@pytest.mark.parametrize("method,path,body", DATA_ENDPOINTS + ADMIN_ENDPOINTS)
def test_non_bearer_prefix(client, method, path, body):
    assert_401(client.request(method, path, json=body, headers={"Authorization": "Basic abc"}))


def test_bearer_without_space_rejected(client, auth):
    key = auth["Authorization"].removeprefix("Bearer ")
    assert_401(client.post("/find-missing", json={"mem_object_names": []}, headers={"Authorization": f"Bearer{key}"}))


@pytest.mark.parametrize("method,path,body", DATA_ENDPOINTS + ADMIN_ENDPOINTS)
def test_wrong_key(client, method, path, body):
    assert_401(client.request(method, path, json=body, headers={"Authorization": "Bearer definitely-wrong-key"}))


def test_data_key_accepted(client, auth):
    r = client.post("/find-missing", json={"mem_object_names": []}, headers=auth)
    assert r.status_code == 200


def test_admin_key_accepted(client, admin_auth):
    assert client.get("/admin/queue", headers=admin_auth).status_code == 200


def test_admin_accepts_data_key_when_no_admin_key(client, auth):
    import os

    if os.environ.get("OCE_CONTRACT_ADMIN_KEY"):
        pytest.skip("已配置独立 admin key，数据面 key 不再放行")
    assert client.get("/admin/queue", headers=auth).status_code == 200
