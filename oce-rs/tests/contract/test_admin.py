"""运维面：凭据 CRUD、队列、GC、统计、报表。"""

import pytest

from conftest import parse_utc, uniq


@pytest.fixture()
def cred(client, admin_auth):
    """创建一条 embed 凭据，结束后清理。"""
    created = []

    def _create(**over):
        body = {
            "kind": "embed",
            "name": uniq("c-"),
            "api_key": uniq("sk-") + "WXYZ",
            "model": uniq("model-"),
            "endpoint": "http://127.0.0.1:1/v1/embeddings",
            "status": "disabled",  # 禁用，避免影响正在运行的服务
            **over,
        }
        r = client.post("/admin/credentials", json=body, headers=admin_auth)
        assert r.status_code == 201, r.text
        created.append(r.json()["id"])
        return body, r.json()

    yield _create
    for cid in created:
        client.delete(f"/admin/credentials/{cid}", headers=admin_auth)


# ---------------------------------------------------------------- 凭据


def test_credential_create_masks_key(cred):
    body, resp = cred()
    assert "api_key" not in resp
    assert resp["api_key_last4"] == body["api_key"][-4:]
    assert resp["kind"] == "embed" and resp["name"] == body["name"]
    assert resp["status"] == "disabled"
    assert resp["priority"] == 100
    assert resp["timeout_seconds"] == 30
    assert isinstance(resp["id"], int)
    for k in ("created_at", "updated_at"):
        if resp.get(k) is not None:
            parse_utc(resp[k])


def test_credential_list_contains_created_and_never_leaks_key(client, admin_auth, cred):
    body, resp = cred()
    r = client.get("/admin/credentials", headers=admin_auth)
    assert r.status_code == 200
    items = r.json()["credentials"]
    assert any(i["id"] == resp["id"] for i in items)
    for i in items:
        assert "api_key" not in i and "api_key_hash" not in i
        assert isinstance(i["api_key_last4"], str)
    assert body["api_key"] not in r.text


def test_credential_conflict_409(client, admin_auth, cred):
    body, _ = cred()
    r = client.post("/admin/credentials", json={**body, "name": uniq("dup-")}, headers=admin_auth)
    assert r.status_code == 409


def test_credential_create_validation_422(client, admin_auth):
    for bad in (
        {"kind": "embed", "name": "", "api_key": "k"},
        {"kind": "embed", "name": "n", "api_key": ""},
        {"kind": "bogus", "name": "n", "api_key": "k"},
        {"kind": "embed", "name": "n", "api_key": "k", "status": "weird"},
        {"name": "n", "api_key": "k"},
    ):
        assert client.post("/admin/credentials", json=bad, headers=admin_auth).status_code == 422


def test_credential_update(client, admin_auth, cred):
    _, resp = cred()
    r = client.patch(
        f"/admin/credentials/{resp['id']}",
        json={"note": "hello", "priority": 7, "api_key": "newsecret-ABCD"},
        headers=admin_auth,
    )
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["note"] == "hello" and out["priority"] == 7
    assert out["api_key_last4"] == "ABCD"
    assert "api_key" not in out
    assert out["name"] == resp["name"]  # 省略的字段不改


def test_credential_update_not_found_404(client, admin_auth):
    r = client.patch("/admin/credentials/999999999", json={"note": "x"}, headers=admin_auth)
    assert r.status_code == 404


def test_credential_delete(client, admin_auth, cred):
    _, resp = cred()
    assert client.delete(f"/admin/credentials/{resp['id']}", headers=admin_auth).status_code == 204
    assert client.delete(f"/admin/credentials/{resp['id']}", headers=admin_auth).status_code == 404


def test_credential_duplicate_override(client, admin_auth, cred):
    body, resp = cred()
    r = client.post(
        f"/admin/credentials/{resp['id']}/duplicate",
        json={"name": uniq("copy-"), "kind": "rerank"},
        headers=admin_auth,
    )
    assert r.status_code == 201, r.text
    dup = r.json()
    try:
        assert dup["id"] != resp["id"]
        assert dup["kind"] == "rerank"
        assert dup["api_key_last4"] == body["api_key"][-4:]  # 省略 api_key 即复用源 key
        assert "api_key" not in dup
    finally:
        client.delete(f"/admin/credentials/{dup['id']}", headers=admin_auth)


def test_credential_duplicate_conflict_409(client, admin_auth, cred):
    _, resp = cred()
    r = client.post(f"/admin/credentials/{resp['id']}/duplicate", json={}, headers=admin_auth)
    assert r.status_code == 409


def test_credential_duplicate_not_found_404(client, admin_auth):
    r = client.post("/admin/credentials/999999999/duplicate", json={}, headers=admin_auth)
    assert r.status_code == 404


def test_credentials_reload(client, admin_auth):
    r = client.post("/admin/credentials/reload", headers=admin_auth)
    assert r.status_code == 200, r.text
    body = r.json()
    assert set(body) == {"reloaded", "pool_size", "reason"}
    assert isinstance(body["reloaded"], bool)
    assert isinstance(body["pool_size"], int)
    assert body["reason"] is None or isinstance(body["reason"], str)


# ---------------------------------------------------------------- 队列 / GC


def test_queue_status_personal_mode(client, admin_auth):
    r = client.get("/admin/queue", headers=admin_auth)
    assert r.status_code == 200
    body = r.json()
    assert body["enabled"] is False
    for k in ("main_size", "inflight", "db_pending"):
        assert isinstance(body[k], int)


def test_queue_requeue_stale(client, admin_auth):
    r = client.post("/admin/queue/requeue-stale", json={}, headers=admin_auth)
    assert r.status_code == 200
    assert isinstance(r.json()["requeued_count"], int)


def test_gc_dry_run_echo(client, admin_auth):
    r = client.post("/admin/gc", json={"ttl_days": 3650, "dry_run": True}, headers=admin_auth)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["dry_run"] is True
    assert body["ttl_days"] == 3650
    for k in ("expired_chains", "expired_blobs", "deletable_blobs", "skipped_inflight",
              "deleted_chains", "deleted_blobs"):
        assert isinstance(body[k], int)
    assert body["deleted_chains"] == 0 and body["deleted_blobs"] == 0


def test_gc_default_is_dry_run(client, admin_auth):
    r = client.post("/admin/gc", json={}, headers=admin_auth)
    assert r.status_code == 200
    assert r.json()["dry_run"] is True and r.json()["ttl_days"] == 30


# ---------------------------------------------------------------- 统计 / 报表


def test_stats_shape(client, admin_auth):
    r = client.get("/admin/stats", params={"window_hours": 6}, headers=admin_auth)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["window_hours"] == 6
    api = body["api_calls"]
    for k in ("count", "error_count", "p50_latency_ms", "p95_latency_ms", "max_latency_ms"):
        assert isinstance(api[k], int)
    assert isinstance(api["avg_latency_ms"], (int, float))
    assert isinstance(body["tokens"], list)
    assert isinstance(body["tokens_total"], int)
    r_ = body["retrieval"]
    assert isinstance(r_["count"], int) and isinstance(r_["empty_count"], int)
    assert isinstance(r_["empty_rate"], (int, float))
    res = body.get("resource")
    if res is not None:
        if res.get("ts"):
            parse_utc(res["ts"])
        assert isinstance(res["mem_rss_bytes"], int)


def test_stats_default_window(client, admin_auth):
    assert client.get("/admin/stats", headers=admin_auth).json()["window_hours"] == 24


REPORTS = ["api-calls", "retrieval", "tokens", "resources"]


@pytest.mark.parametrize("name", REPORTS)
def test_report_shape_and_bucket(client, admin_auth, name):
    r = client.get(f"/admin/reports/{name}", params={"window_hours": 12, "bucket": "day"}, headers=admin_auth)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["window_hours"] == 12
    assert body["bucket"] == "day"
    assert isinstance(body["buckets"], list)
    for b in body["buckets"]:
        parse_utc(b["ts"])


@pytest.mark.parametrize("name", REPORTS)
def test_report_default_bucket_hour(client, admin_auth, name):
    body = client.get(f"/admin/reports/{name}", headers=admin_auth).json()
    assert body["bucket"] == "hour" and body["window_hours"] == 24


@pytest.mark.parametrize("name", REPORTS)
def test_report_bad_bucket_422_string_detail(client, admin_auth, name):
    r = client.get(f"/admin/reports/{name}", params={"bucket": "week"}, headers=admin_auth)
    assert r.status_code == 422
    assert isinstance(r.json()["detail"], str)


@pytest.mark.parametrize("name", REPORTS)
def test_report_window_clamped(client, admin_auth, name):
    assert client.get(f"/admin/reports/{name}", params={"window_hours": 9999}, headers=admin_auth).json()["window_hours"] == 720
    assert client.get(f"/admin/reports/{name}", params={"window_hours": 0}, headers=admin_auth).json()["window_hours"] == 1


def test_api_calls_report_sections(client, admin_auth, upload):
    upload([(f"{uniq()}/a.py", "a = 1\n")])  # 保证至少有一条调用记录
    body = client.get("/admin/reports/api-calls", headers=admin_auth).json()
    assert isinstance(body["endpoints"], list) and isinstance(body["errors"], list)
    for e in body["endpoints"]:
        assert isinstance(e["endpoint"], str) and isinstance(e["method"], str)
        assert isinstance(e["count"], int)


def test_retrieval_report_sections(client, admin_auth):
    body = client.get("/admin/reports/retrieval", headers=admin_auth).json()
    for k in ("stages", "intents", "scopes"):
        assert isinstance(body[k], list)


def test_tokens_report_sections(client, admin_auth):
    body = client.get("/admin/reports/tokens", headers=admin_auth).json()
    for k in ("models", "credentials"):
        assert isinstance(body[k], list)
    assert isinstance(body["tokens_total"], int)


def test_resources_report_sections(client, admin_auth):
    body = client.get("/admin/reports/resources", headers=admin_auth).json()
    assert isinstance(body["disk_total_bytes"], int)
    assert isinstance(body["disk_growth_bytes_per_day"], (int, float))
    assert body["disk_days_until_full"] is None or isinstance(body["disk_days_until_full"], (int, float))


@pytest.mark.parametrize("kind", ["slow", "empty"])
def test_query_reports(client, admin_auth, kind):
    r = client.get(f"/admin/reports/retrieval/{kind}-queries", params={"window_hours": 9999, "limit": 9999}, headers=admin_auth)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["window_hours"] == 720
    assert isinstance(body["items"], list) and len(body["items"]) <= 500
    for it in body["items"]:
        parse_utc(it["ts"])
        assert isinstance(it["total_ms"], int) and isinstance(it["hit_count"], int)
        assert isinstance(it["path_boosted"], bool)


@pytest.mark.parametrize("kind", ["slow", "empty"])
def test_query_reports_limit_clamped_low(client, admin_auth, kind):
    r = client.get(f"/admin/reports/retrieval/{kind}-queries", params={"limit": 0}, headers=admin_auth)
    assert r.status_code == 200 and len(r.json()["items"]) <= 1


def test_index_inventory_fields(client, admin_auth):
    body = client.get("/admin/reports/index-inventory", headers=admin_auth).json()
    ints = ["blob_total", "blob_retrying", "blob_content_bytes", "chunk_total", "chunk_pending_embed",
            "chunk_content_bytes", "blob_chunk_links", "symbol_total", "chain_total",
            "chain_stale_7d", "chain_stale_30d", "staging_rows"]
    for k in ints:
        assert isinstance(body[k], int), k
    for k in ("blob_by_status", "blob_by_language", "chunk_by_type", "symbol_by_kind"):
        assert isinstance(body[k], list)
        for it in body[k]:
            assert isinstance(it["key"], str) and isinstance(it["count"], int)


def test_storage_fields(client, admin_auth):
    body = client.get("/admin/reports/storage", headers=admin_auth).json()
    assert isinstance(body["dialect"], str)
    assert isinstance(body["total_table_bytes"], int)
    assert isinstance(body["tables"], list)
    for t in body["tables"]:
        assert isinstance(t["table"], str) and isinstance(t["bytes"], int)
    assert isinstance(body["data_files"], list)
    assert isinstance(body["data_dir_total_bytes"], int)
    assert body["data_dir"] is None or isinstance(body["data_dir"], str)
    v = body.get("vector")
    if v is not None:
        assert isinstance(v["mode"], str) and isinstance(v["collections"], list)
