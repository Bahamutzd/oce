"""热改检索配置 /admin/bench/retrieval-config。

启用热改的实例（OCE_CONTRACT_HOT_CONFIG=1）才运行；未启用时 GET/POST 应为 409（见末尾用例，
由 OCE_CONTRACT_HOT_CONFIG_DISABLED=1 触发）。
"""

import os

import pytest

from conftest import HOT_CONFIG

URL = "/admin/bench/retrieval-config"
hot = pytest.mark.hot_config


def _first_int_field(effective_retrieval):
    for k, v in effective_retrieval.items():
        if isinstance(v, int) and not isinstance(v, bool) and v >= 10:
            return k, v
    pytest.skip("effective.retrieval 中没有可用的整数字段")


@hot
def test_get_shape(client, admin_auth):
    r = client.get(URL, headers=admin_auth)
    assert r.status_code == 200, r.text
    body = r.json()
    assert isinstance(body["generation"], int)
    for k in ("retrieval", "flags", "milvus", "rerank"):
        assert isinstance(body["effective"][k], dict)


@hot
def test_read_after_write_and_generation(client, admin_auth):
    g0 = client.get(URL, headers=admin_auth).json()
    key, old = _first_int_field(g0["effective"]["retrieval"])
    new = old + 1
    r = client.post(URL, json={"retrieval": {key: new}}, headers=admin_auth)
    assert r.status_code == 200, r.text
    assert r.json()["generation"] > g0["generation"]
    assert r.json()["effective"]["retrieval"][key] == new
    g1 = client.get(URL, headers=admin_auth).json()
    assert g1["effective"]["retrieval"][key] == new
    assert g1["generation"] == r.json()["generation"]
    # 还原
    r2 = client.post(URL, json={"retrieval": {key: old}}, headers=admin_auth)
    assert r2.status_code == 200
    assert r2.json()["generation"] > g1["generation"]
    assert client.get(URL, headers=admin_auth).json()["effective"]["retrieval"][key] == old


@hot
def test_string_value_coerced_to_int(client, admin_auth):
    g0 = client.get(URL, headers=admin_auth).json()
    key, old = _first_int_field(g0["effective"]["retrieval"])
    r = client.post(URL, json={"retrieval": {key: "30"}}, headers=admin_auth)
    try:
        assert r.status_code == 200, r.text
        v = r.json()["effective"]["retrieval"][key]
        assert v == 30 and isinstance(v, int)
    finally:
        client.post(URL, json={"retrieval": {key: old}}, headers=admin_auth)


@hot
def test_unknown_field_422(client, admin_auth):
    r = client.post(URL, json={"retrieval": {"no_such_field_xyz": 1}}, headers=admin_auth)
    assert r.status_code == 422
    assert r.json()["detail"]["code"] == "HOT_CONFIG_UNKNOWN_FIELD"


@hot
def test_unknown_field_does_not_bump_generation(client, admin_auth):
    g0 = client.get(URL, headers=admin_auth).json()["generation"]
    client.post(URL, json={"flags": {"no_such_flag_xyz": True}}, headers=admin_auth)
    assert client.get(URL, headers=admin_auth).json()["generation"] == g0


@hot
def test_out_of_range_422(client, admin_auth):
    g0 = client.get(URL, headers=admin_auth).json()
    key, _ = _first_int_field(g0["effective"]["retrieval"])
    r = client.post(URL, json={"retrieval": {key: -1000000}}, headers=admin_auth)
    assert r.status_code == 422
    assert r.json()["detail"]["code"] == "HOT_CONFIG_OUT_OF_RANGE"
    assert client.get(URL, headers=admin_auth).json()["generation"] == g0["generation"]


@hot
def test_empty_patch_ok(client, admin_auth):
    r = client.post(URL, json={}, headers=admin_auth)
    assert r.status_code == 200


@hot
def test_requires_auth(client):
    assert client.get(URL).status_code == 401


@pytest.mark.skipif(
    HOT_CONFIG or os.environ.get("OCE_CONTRACT_HOT_CONFIG_DISABLED") != "1",
    reason="仅对未启用热改的实例运行（OCE_CONTRACT_HOT_CONFIG_DISABLED=1）",
)
def test_disabled_returns_409(client, admin_auth):
    assert client.get(URL, headers=admin_auth).status_code == 409
    assert client.post(URL, json={}, headers=admin_auth).status_code == 409
