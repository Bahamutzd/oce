"""索引进行中的检索尾延迟压测（Python 版与 Rust 版共用，只走 HTTP）。

流程：
1. 上传 warm 仓库（默认 flask）并等其全部索引完成，作为检索工作集。
2. 并发进行：一路持续分批上传 load 仓库（默认 cc-switch）触发索引；
   `--concurrency` 路持续对 warm 工作集发检索（问题取自 warm 仓库的评测集）。
3. 上传结束或到达 `--window` 秒即停止，统计窗口内检索延迟分位数、错误数、上传吞吐。

用法：python concurrency.py --base-url http://127.0.0.1:8987 --api-key K --out result.json
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import subprocess
import time
from pathlib import Path

import httpx

CORPORA = Path("/data/oce-bench/corpora")
DATASETS = Path("/data/oce-bench/oce-py/bench/datasets")
MAX_FILE_BYTES = 512 * 1024


def load_files(repo: Path) -> list[tuple[str, str]]:
    """git 跟踪的文本文件（跳过二进制与超大文件）。"""
    names = subprocess.run(
        ["git", "-C", str(repo), "ls-files"], check=True, capture_output=True, text=True
    ).stdout.splitlines()
    files = []
    for name in names:
        path = repo / name
        if not path.is_file() or path.stat().st_size > MAX_FILE_BYTES:
            continue
        try:
            content = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        # 跳过二进制与空白文件：Python 版对空白文件切出 0 块后不会置 ready（永远 nonindexed），
        # 预热阶段会等不到索引完成；两版输入保持一致。
        if "\x00" not in content and content.strip():
            files.append((name, content))
    return files


def blob_name(path: str, content: str) -> str:
    return hashlib.sha256((path + content).encode("utf-8")).hexdigest()


def pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    return round(values[min(len(values) - 1, int(round(q * (len(values) - 1))))], 1)


async def upload(client: httpx.AsyncClient, files: list[tuple[str, str]], batch: int) -> list[str]:
    names: list[str] = []
    for i in range(0, len(files), batch):
        chunk = files[i : i + batch]
        resp = await client.post(
            "/batch-upload", json={"blobs": [{"path": p, "content": c} for p, c in chunk]}
        )
        resp.raise_for_status()
        names.extend(resp.json()["blob_names"])
    return names


async def wait_indexed(client: httpx.AsyncClient, names: list[str], timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = await client.post("/agents/blob-status", json={"blobs": {"added_blobs": names}})
        resp.raise_for_status()
        data = resp.json()
        if not data["unknown_blob_names"] and not data["nonindexed_blob_names"]:
            return
        await asyncio.sleep(1)
    raise TimeoutError("warm 仓库未在时限内完成索引")


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--warm", default="flask")
    parser.add_argument("--load", default="cc-switch")
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--window", type=float, default=180.0)
    parser.add_argument("--batch", type=int, default=20)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    headers = {"Authorization": f"Bearer {args.api_key}"}
    timeout = httpx.Timeout(600.0)
    async with httpx.AsyncClient(base_url=args.base_url, headers=headers, timeout=timeout) as client:
        warm_files = load_files(CORPORA / args.warm)
        warm_names = await upload(client, warm_files, args.batch)
        await wait_indexed(client, warm_names, timeout=1800)

        queries = [
            json.loads(line)["query"]
            for line in (DATASETS / f"{args.warm}-retrieval-benchmark.jsonl").read_text().splitlines()
            if line.strip()
        ]
        load_files_list = load_files(CORPORA / args.load)
        stop = asyncio.Event()
        latencies: list[float] = []
        errors: list[str] = []
        uploaded = 0

        async def loader() -> None:
            nonlocal uploaded
            for i in range(0, len(load_files_list), args.batch):
                if stop.is_set():
                    return
                chunk = load_files_list[i : i + args.batch]
                try:
                    resp = await client.post(
                        "/batch-upload",
                        json={"blobs": [{"path": p, "content": c} for p, c in chunk]},
                    )
                    resp.raise_for_status()
                    uploaded += len(chunk)
                except httpx.HTTPError as exc:
                    errors.append(f"upload: {exc!r}"[:200])
            stop.set()

        async def searcher(worker: int) -> None:
            i = worker
            while not stop.is_set():
                query = queries[i % len(queries)]
                i += args.concurrency
                started = time.perf_counter()
                try:
                    resp = await client.post(
                        "/agents/codebase-retrieval",
                        json={"information_request": query, "blobs": {"added_blobs": warm_names}},
                    )
                    resp.raise_for_status()
                    latencies.append((time.perf_counter() - started) * 1000)
                except httpx.HTTPError as exc:
                    errors.append(f"search: {exc!r}"[:200])

        async def timer() -> None:
            try:
                await asyncio.wait_for(stop.wait(), timeout=args.window)
            except asyncio.TimeoutError:
                stop.set()

        started = time.perf_counter()
        await asyncio.gather(loader(), timer(), *(searcher(w) for w in range(args.concurrency)))
        elapsed = time.perf_counter() - started

    result = {
        "window_seconds": round(elapsed, 1),
        "uploaded_files": uploaded,
        "load_files_total": len(load_files_list),
        "upload_files_per_sec": round(uploaded / elapsed, 2),
        "searches": len(latencies),
        "search_qps": round(len(latencies) / elapsed, 2),
        "search_p50_ms": pct(latencies, 0.50),
        "search_p95_ms": pct(latencies, 0.95),
        "search_p99_ms": pct(latencies, 0.99),
        "search_max_ms": round(max(latencies), 1) if latencies else None,
        "errors": len(errors),
        "error_samples": errors[:5],
    }
    Path(args.out).write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
