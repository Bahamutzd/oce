"""harness 并发上传 + 工作集声明（checkpoint/added）测试（MockTransport，不起真服务）。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx
import pytest

from oce.bench.client import BenchClient
from oce.bench.harness import IndexOutcome, evaluate, index_repository


class FakeServer:
    """记录上传并发峰值 / 检索请求体的假服务。"""

    def __init__(self, *, upload_delay: float = 0.0, checkpoint_status: int = 200) -> None:
        self.upload_delay = upload_delay
        self.checkpoint_status = checkpoint_status
        self.in_flight = 0
        self.max_in_flight = 0
        self.upload_batches: list[list[str]] = []
        self.checkpoint_bodies: list[dict] = []
        self.retrieve_bodies: list[dict] = []
        self.fail_paths: set[str] = set()

    async def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content) if request.content else {}
        if path == "/batch-upload":
            paths = [b["path"] for b in body["blobs"]]
            self.upload_batches.append(paths)
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            try:
                await asyncio.sleep(self.upload_delay)
            finally:
                self.in_flight -= 1
            if any(p in self.fail_paths for p in paths):
                return httpx.Response(500, text="boom")
            return httpx.Response(200, json={"blob_names": [f"n-{p}" for p in paths]})
        if path == "/find-missing":
            return httpx.Response(
                200, json={"unknown_memory_names": [], "nonindexed_blob_names": []}
            )
        if path == "/agents/blob-status":
            return httpx.Response(
                200, json={"unknown_blob_names": [], "nonindexed_blob_names": []}
            )
        if path == "/checkpoint-blobs":
            self.checkpoint_bodies.append(body)
            if self.checkpoint_status != 200:
                return httpx.Response(self.checkpoint_status, text="no checkpoint")
            return httpx.Response(200, json={"new_checkpoint_id": "ckpt-xyz"})
        if path == "/agents/codebase-retrieval":
            self.retrieve_bodies.append(body)
            return httpx.Response(
                200,
                json={
                    "formatted_retrieval": "Path: f0.py\nx",
                    "codebase_retrieval_elapsed_ms": 1,
                },
            )
        return httpx.Response(404, text=path)


def _client(server: FakeServer) -> BenchClient:
    client = BenchClient("http://test", "key", poll_interval=0.01)
    client._client = httpx.AsyncClient(  # noqa: SLF001
        base_url="http://test", transport=httpx.MockTransport(server.handler)
    )
    return client


@pytest.fixture
def many_files_repo(tmp_path: Path) -> Path:
    """40 个文件；配合 small_batches（每批 3 个）切成 14 个批次。"""
    repo = tmp_path / "repo"
    repo.mkdir()
    for i in range(40):
        (repo / f"f{i}.py").write_text(f"def f{i}():\n    return {i}\n", encoding="utf-8")
    return repo


@pytest.fixture(autouse=True)
def small_batches(monkeypatch):
    monkeypatch.setattr("oce.bench.blobs.MAX_BATCH_FILES", 3)


@pytest.fixture
def queries_file(tmp_path: Path) -> Path:
    path = tmp_path / "q.jsonl"
    rows = [
        {"query_id": f"q{i}", "category": "c", "difficulty": 1,
         "query": f"where is f{i}", "expected_files": ["f0.py"]}
        for i in range(3)
    ]
    path.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")
    return path


async def _index(server: FakeServer, repo: Path, **kwargs) -> IndexOutcome:
    async with _client(server) as client:
        return await index_repository(client, repo, embedding_timeout=5.0, **{
            "reuse_index": False, **kwargs
        })


@pytest.mark.asyncio
async def test_concurrent_upload_matches_serial(many_files_repo):
    serial_server = FakeServer()
    serial = await _index(serial_server, many_files_repo, upload_concurrency=1, workset="added")
    conc_server = FakeServer(upload_delay=0.01)
    conc = await _index(conc_server, many_files_repo, upload_concurrency=4, workset="added")

    assert serial.blob_names == conc.blob_names
    assert len(serial.blob_names) == 40
    assert serial.skipped == conc.skipped
    assert serial_server.max_in_flight == 1
    assert len(serial_server.upload_batches) == 14
    assert sorted(map(tuple, serial_server.upload_batches)) == sorted(
        map(tuple, conc_server.upload_batches)
    )
    assert conc.upload_concurrency == 4


@pytest.mark.asyncio
async def test_concurrent_upload_respects_limit(many_files_repo):
    server = FakeServer(upload_delay=0.02)
    await _index(server, many_files_repo, upload_concurrency=3, workset="added")
    assert 1 < server.max_in_flight <= 3


@pytest.mark.asyncio
async def test_concurrent_upload_failure_aborts(many_files_repo):
    server = FakeServer(upload_delay=0.01)
    server.fail_paths = {"f10.py"}
    with pytest.raises(Exception) as excinfo:
        await _index(server, many_files_repo, upload_concurrency=4, workset="added")
    assert "500" in str(excinfo.value)


@pytest.mark.asyncio
async def test_checkpoint_workset_queries_only_send_checkpoint_id(many_files_repo, queries_file):
    server = FakeServer()
    async with _client(server) as client:
        run = await evaluate(
            client, many_files_repo, queries_file,
            embedding_timeout=5.0, upload_concurrency=2, workset="checkpoint",
        )
    assert run.index.checkpoint_id == "ckpt-xyz"
    assert len(server.checkpoint_bodies) == 1
    ckpt = server.checkpoint_bodies[0]["blobs"]
    assert ckpt["checkpoint_id"] is None and len(ckpt["added_blobs"]) == 40
    assert len(server.retrieve_bodies) == 3
    for body in server.retrieve_bodies:
        assert body["blobs"] == {
            "checkpoint_id": "ckpt-xyz", "added_blobs": [], "deleted_blobs": [],
        }


@pytest.mark.asyncio
async def test_added_workset_keeps_legacy_behavior(many_files_repo, queries_file):
    server = FakeServer()
    async with _client(server) as client:
        run = await evaluate(
            client, many_files_repo, queries_file,
            embedding_timeout=5.0, upload_concurrency=1, workset="added",
        )
    assert run.index.checkpoint_id is None
    assert server.checkpoint_bodies == []
    for body in server.retrieve_bodies:
        assert body["blobs"]["checkpoint_id"] is None
        assert body["blobs"]["added_blobs"] == run.index.blob_names


@pytest.mark.asyncio
async def test_reuse_index_creates_checkpoint(many_files_repo):
    server = FakeServer()
    outcome = await _index(server, many_files_repo, reuse_index=True, workset="checkpoint")
    assert outcome.reused and outcome.checkpoint_id == "ckpt-xyz"
    assert server.upload_batches == []
    assert len(server.checkpoint_bodies[0]["blobs"]["added_blobs"]) == 40


@pytest.mark.asyncio
@pytest.mark.parametrize("reuse", [False, True])
async def test_checkpoint_failure_gives_clear_error(many_files_repo, reuse):
    server = FakeServer(checkpoint_status=500)
    with pytest.raises(RuntimeError, match="/checkpoint-blobs.*--workset added"):
        await _index(server, many_files_repo, reuse_index=reuse, workset="checkpoint")


@pytest.mark.asyncio
async def test_unknown_workset_rejected(many_files_repo):
    with pytest.raises(ValueError, match="workset"):
        await _index(FakeServer(), many_files_repo, workset="bogus")


class _BlockingClient:
    """含 f0.py 的那一批立即抛错，其余批阻塞到被取消；记录取消情况。

    按「整批是否含 f0.py」判断，而不是看批首：`iter_source_blobs()` 直接用 `os.walk()` 的目录项顺序，
    文件系统不保证创建顺序，f0.py 可能落在任一批的任意位置。
    """

    def __init__(self) -> None:
        self.cancelled = 0
        self.started = asyncio.Event()

    async def upload_batch(self, batch):
        if any(blob.path == "f0.py" for blob in batch):
            await asyncio.sleep(0)
            raise RuntimeError("upload failed")
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        return [], []


@pytest.mark.asyncio
@pytest.mark.parametrize("concurrency,files", [(4, 6), (4, 12), (8, 5)])
async def test_failure_cancels_blocked_uploads_promptly(many_files_repo, concurrency, files):
    """批次数少于并发数 / 失败恰在尾批阶段：失败必须及时抛出并取消阻塞批。"""
    for i in range(files, 40):
        (many_files_repo / f"f{i}.py").unlink()
    client = _BlockingClient()
    with pytest.raises(RuntimeError, match="upload failed"):
        await asyncio.wait_for(
            index_repository(
                client, many_files_repo, reuse_index=False, embedding_timeout=5.0,
                upload_concurrency=concurrency, workset="added",
            ),
            timeout=5,
        )
    assert client.cancelled >= 1
