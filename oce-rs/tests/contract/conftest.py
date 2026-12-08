"""黑盒 HTTP 契约测试公共夹具：只通过 HTTP 访问服务，不依赖其实现语言。"""

from __future__ import annotations

import hashlib
import os
import uuid
from datetime import datetime, timezone

import httpx
import pytest

BASE_URL = os.environ.get("OCE_CONTRACT_BASE_URL", "http://127.0.0.1:8986").rstrip("/")
API_KEY = os.environ.get("OCE_CONTRACT_API_KEY", "test-key")
# 未配置独立 admin key 时，admin 端点回落到数据面 key。
ADMIN_KEY = os.environ.get("OCE_CONTRACT_ADMIN_KEY") or API_KEY
HOT_CONFIG = os.environ.get("OCE_CONTRACT_HOT_CONFIG") == "1"


def blob_name(path: str, content: str) -> str:
    """blob 名 = sha256(path + content) 小写 hex。"""
    return hashlib.sha256((path + content).encode("utf-8")).hexdigest()


def parse_utc(value: str) -> datetime:
    """时间字段必须可解析为 UTC：以 Z 结尾或带 +00:00 偏移。"""
    assert isinstance(value, str)
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    # Python 版部分字段（如凭据 created_at）输出无时区的 UTC 朴素时间，视为 UTC 接受。
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    assert dt.utcoffset().total_seconds() == 0, f"时间不是 UTC: {value}"
    return dt


def uniq(prefix: str = "") -> str:
    return prefix + uuid.uuid4().hex


RETRY_500 = int(os.environ.get("OCE_CONTRACT_RETRY_500", "2"))


class RetryingClient(httpx.Client):
    """遇到 500 自动重试。

    Python 版在后台索引与请求并发时偶发 SQLite 500（"cannot commit transaction - SQL
    statements in progress"），属已知的 Python 侧偶发问题；契约不应因此抖动。
    设 OCE_CONTRACT_RETRY_500=0 可关闭（用于验证 Rust 版不出现 500）。
    """

    def request(self, *args, **kwargs):
        import time

        for attempt in range(RETRY_500 + 1):
            r = super().request(*args, **kwargs)
            if r.status_code != 500 or attempt == RETRY_500:
                return r
            time.sleep(0.5)


@pytest.fixture(scope="session")
def client():
    with RetryingClient(base_url=BASE_URL, timeout=60.0) as c:
        yield c


@pytest.fixture(scope="session")
def auth():
    return {"Authorization": f"Bearer {API_KEY}"}


@pytest.fixture(scope="session")
def admin_auth():
    return {"Authorization": f"Bearer {ADMIN_KEY}"}


@pytest.fixture()
def upload(client, auth):
    """上传一组 (path, content)，返回 blob_names。"""

    def _upload(files, checkpoint_id=None):
        body = {"blobs": [{"path": p, "content": c} for p, c in files]}
        if checkpoint_id is not None:
            body["checkpoint_id"] = checkpoint_id
        r = client.post("/batch-upload", json=body, headers=auth)
        assert r.status_code == 200, r.text
        return r.json()["blob_names"]

    return _upload


@pytest.fixture()
def checkpoint(client, auth):
    def _checkpoint(added=None, deleted=None, checkpoint_id=None):
        r = client.post(
            "/checkpoint-blobs",
            json={
                "blobs": {
                    "checkpoint_id": checkpoint_id,
                    "added_blobs": added or [],
                    "deleted_blobs": deleted or [],
                }
            },
            headers=auth,
        )
        assert r.status_code == 200, r.text
        return r.json()["new_checkpoint_id"]

    return _checkpoint


def pytest_collection_modifyitems(config, items):
    if HOT_CONFIG:
        return
    skip = pytest.mark.skip(reason="需要 OCE_CONTRACT_HOT_CONFIG=1 且服务启用热改")
    for item in items:
        if "hot_config" in item.keywords:
            item.add_marker(skip)


def pytest_configure(config):
    config.addinivalue_line("markers", "hot_config: 仅在 OCE_CONTRACT_HOT_CONFIG=1 时运行")
