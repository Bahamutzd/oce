#!/usr/bin/env python3
"""BCE 评测适配器：上传 -> 等索引(含向量) -> 串行检索 -> 复用 oce.bench.scoring 评分 -> 汇总 JSON。

必须用 OCE 的 venv 解释器运行（需要 oce.bench.*）：
  /data/oce-bench/oce-py/.venv/bin/python bce_eval.py --repo flask --out result.json

只依赖标准库 + oce.bench。凭据不经过本脚本命令行；配置模型时从环境变量读取，不打印。
"""
from __future__ import annotations

import argparse
import html
import http.cookiejar
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from oce.bench.blobs import iter_source_blobs, make_batches
from oce.bench.harness import EvaluationRow, load_queries
from oce.bench.report import compute_by_category, compute_totals, percentile
from oce.bench.scoring import score_query

DATASETS = Path(os.environ.get("OCE_DATASETS", "/data/oce-bench/oce-py/bench/datasets"))
CORPORA = Path(os.environ.get("OCE_CORPORA", "/data/oce-bench/corpora"))


# --------------------------------------------------------------------------- HTTP
class Http:
    """极简 JSON 客户端（urllib，带 cookie 以便登录管理端接口）。"""

    def __init__(self, base: str):
        self.base = base.rstrip("/")
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))
        self.headers: dict[str, str] = {}

    def call(self, method: str, path: str, body=None, timeout=120.0) -> dict:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        for k, v in self.headers.items():
            req.add_header(k, v)
        try:
            with self.opener.open(req, timeout=timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"{method} {path} -> HTTP {exc.code}: {exc.read()[:300]!r}") from None
        return json.loads(raw) if raw else {}


# ------------------------------------------------------------------ 配置 / 鉴权
def provision(base: str, admin_user: str, admin_pass: str, mode: str) -> str:
    """登录管理员 -> 写检索设置 -> 生成个人 ACE token（返回 token，不打印）。

    管理员不受 RPM/每日配额/存储上限约束（reserveQuota 对 admin 直接放行），
    因此评测直接用管理员的个人 token，无需另建用户、无需改配额。
    """
    c = Http(base)
    login = c.call("POST", "/api/v1/auth/login", {"username": admin_user, "password": admin_pass})
    c.headers["X-CSRF-Token"] = login["csrf_token"]
    settings: dict = {
        # 嵌入/重排由环境变量给出默认值；这里显式固定维度与重排开关，保证两种模式一致
        "embedding_dimensions": int(os.environ.get("EMBED_DIMENSIONS", "1024")),
        "reranker_enabled": True,
        "reranker_model": os.environ["RERANK_MODEL"],
        "reranker_top_k": int(os.environ.get("BCE_RERANK_TOP_K", "24")),
    }
    if mode == "nollm":
        settings["summary_budget"] = 0  # 关闭 LLM chunk 摘要（规则式文件描述仍在，BCE 无法关）
    # 重排与嵌入密钥不同时才单独配置重排端点
    if os.environ.get("RERANK_API_KEY") and os.environ.get("RERANK_API_KEY") != os.environ.get("EMBED_API_KEY"):
        settings["reranker_separate"] = True
        settings["reranker_url"] = os.environ["RERANK_ENDPOINT"].removesuffix("/rerank")
        settings["reranker_api_key"] = os.environ["RERANK_API_KEY"]
    c.call("PATCH", "/api/v1/admin/settings/retrieval", settings)
    return c.call("POST", "/api/v1/me/ace-token", {})["token"]


# ------------------------------------------------------------------ 资源采样
def _proc_kb(pid: int, key: str) -> int:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith(key + ":"):
                return int(line.split()[1])
    except OSError:
        pass
    return 0


def _postgres_rss_kb() -> int:
    """所有 postgres 进程 RSS 之和（含共享缓冲重复计数，仅作量级参考）。"""
    total = 0
    for p in Path("/proc").iterdir():
        if p.name.isdigit():
            try:
                if (p / "comm").read_text().strip() == "postgres":
                    total += _proc_kb(int(p.name), "VmRSS")
            except OSError:
                pass
    return total


class RssSampler(threading.Thread):
    """后台每 100ms 采样 BCE 进程 RSS；峰值同时参考内核维护的 VmHWM。"""

    def __init__(self, pid: int):
        super().__init__(daemon=True)
        self.pid, self.stop_evt = pid, threading.Event()
        self.peak_kb = self.pg_peak_kb = 0

    def run(self):
        while not self.stop_evt.is_set():
            self.peak_kb = max(self.peak_kb, _proc_kb(self.pid, "VmRSS"))
            self.pg_peak_kb = max(self.pg_peak_kb, _postgres_rss_kb())
            self.stop_evt.wait(0.1)

    def finish(self) -> tuple[float, float]:
        self.stop_evt.set()
        self.join(2)
        peak = max(self.peak_kb, _proc_kb(self.pid, "VmHWM"))
        return peak / 1024, self.pg_peak_kb / 1024


# ------------------------------------------------------------------ 索引等待
def psql(db: str, sql: str) -> str:
    out = subprocess.run(
        ["sudo", "-u", "postgres", "psql", "-d", db, "-tAc", sql],
        capture_output=True, text=True, timeout=60,
    )
    if out.returncode != 0:
        raise RuntimeError(f"psql 失败: {out.stderr.strip()[:200]}")
    return out.stdout.strip()


# “还没有向量的 chunk”：与 BCE 自己的 BlobsMissingEmbeddings 同口径
# （content_hash 为空走 chunk_vectors，否则走 hash_vectors）。评测库每次重建，全库统计即本语料。
MISSING_SQL = """
SELECT count(*) FROM chunks c WHERE
 (c.content_hash='' AND NOT EXISTS (SELECT 1 FROM chunk_vectors cv WHERE cv.chunk_id=c.id))
 OR (c.content_hash<>'' AND NOT EXISTS (SELECT 1 FROM hash_vectors hv WHERE hv.content_hash=c.content_hash))
"""


def wait_vectors(db: str, timeout: float, log) -> dict:
    """等所有 chunk 向量落库。连续 3 次(1s 间隔)缺失数为 0 且 chunk 总数不变才算完成。"""
    started = time.monotonic()
    stable, last_total, last_log = 0, -1, 0.0
    t99 = None  # 缺向量占比首次 <=1% 的时刻：BCE 的尾部残留要等 10 分钟周期回填，单列出来便于看“实际可用”时间
    while time.monotonic() - started < timeout:
        total = int(psql(db, "SELECT count(*) FROM chunks") or 0)
        missing = int(psql(db, MISSING_SQL) or 0)
        if time.monotonic() - last_log > 15:
            log(f"  向量进度: chunks={total} 缺向量={missing}")
            last_log = time.monotonic()
        if t99 is None and total > 0 and missing <= total * 0.01:
            t99 = time.monotonic() - started
        if total > 0 and missing == 0 and total == last_total:
            stable += 1
            if stable >= 3:
                return {"chunks": total, "missing": 0, "timed_out": False, "t99_s": t99}
        else:
            stable = 0
        last_total = total
        time.sleep(1)
    return {"chunks": last_total, "missing": int(psql(db, MISSING_SQL) or 0), "timed_out": True, "t99_s": t99}


# ------------------------------------------------------------------ 检索
PATH_RE = re.compile(r'<file path="([^"]*)"')


def bce_to_oce_formatted(formatted: str) -> str:
    """把 BCE 的 <file path="..." start_line=.. end_line=..> 转成 OCE 的 ``Path: xxx`` 行。

    - 按出现顺序逐个输出（BCE 已按相关度排序；同文件多片段由 extract_paths 去重）
    - path 经 html.escape 转义，需 unescape
    - 评分入口 score_query 仍是 oce.bench.scoring 原函数，口径零改动
    """
    return "\n".join(f"Path: {html.unescape(p)}" for p in PATH_RE.findall(formatted))


def read_new_log(path: Path, offset: int) -> tuple[str, int]:
    try:
        with path.open("rb") as fh:
            fh.seek(offset)
            data = fh.read()
        return data.decode("utf-8", "replace"), offset + len(data)
    except OSError:
        return "", offset


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", required=True, choices=["flask", "cc-switch"])
    ap.add_argument("--out", required=True)
    ap.add_argument("--base", default=os.environ.get("BCE_BASE", "http://127.0.0.1:18181"))
    ap.add_argument("--mode", default="nollm", choices=["nollm", "full"], help="仅作记录/配置 summary_budget")
    ap.add_argument("--db", default=os.environ.get("BCE_DB", "bce_eval"))
    ap.add_argument("--run-dir", default=os.environ.get("BCE_RUN", "/data/oce-bench/bce/run"))
    ap.add_argument("--admin-user", default="admin")
    ap.add_argument("--admin-pass", default=os.environ.get("BCE_ADMIN_PASS", "bce-eval-admin-pass-2026"))
    ap.add_argument("--embed-timeout", type=float, default=3600)
    ap.add_argument("--query-timeout", type=float, default=60)
    ap.add_argument("--limit", type=int, default=0, help="只跑前 N 题（调试）")
    ap.add_argument("--send-full-scope", action="store_true",
                    help="每题都带全量 added_blobs（对齐 OCE harness）；默认首题带全量，之后用 checkpoint_id")
    args = ap.parse_args()

    log = lambda m: print(m, file=sys.stderr, flush=True)  # noqa: E731
    repo_root = CORPORA / args.repo
    queries = load_queries(DATASETS / f"{args.repo}-retrieval-benchmark.jsonl")
    if args.limit:
        queries = queries[: args.limit]
    run_dir = Path(args.run_dir)
    pid = int((run_dir / "bce.pid").read_text())
    log_path = run_dir / "bce.log"

    token = provision(args.base, args.admin_user, args.admin_pass, args.mode)
    api = Http(args.base)
    api.headers["Authorization"] = f"Bearer {token}"

    sampler = RssSampler(pid)
    sampler.start()
    wall0 = time.monotonic()

    # ---- 上传：/blobs/missing 探测 -> /batch-upload 只传缺失（与真实客户端同协议）----
    t_up = time.monotonic()
    blobs = list(iter_source_blobs(repo_root))
    names = [b.blob_name for b in blobs]  # sha256(path+content)，与 BCE indexer.BlobName 一致
    missing = set(api.call("POST", "/blobs/missing", {"blob_names": names})["missing"])
    todo = [b for b in blobs if b.blob_name in missing]
    log(f"文件 {len(blobs)}，待上传 {len(todo)}")
    upload_errors, server_names = 0, []
    for i, batch in enumerate(make_batches(iter(todo)), 1):
        try:
            resp = api.call("POST", "/batch-upload", {
                "blobs": [{"path": b.path, "content": b.content} for b in batch],
                "project_name": args.repo,
            }, timeout=300)
            server_names += resp.get("blob_names", [])
        except Exception as exc:  # noqa: BLE001
            upload_errors += 1
            log(f"上传批次 {i} 失败: {exc}")
    upload_s = time.monotonic() - t_up

    # ---- 等向量：词法索引在上传即写入（可立即检索），向量后台填充 ----
    log("等待向量补全...")
    vec = wait_vectors(args.db, args.embed_timeout, log)
    index_total_s = time.monotonic() - t_up
    log(f"索引完成: upload={upload_s:.1f}s total={index_total_s:.1f}s {vec}")

    # ---- 串行检索 ----
    rows: list[EvaluationRow] = []
    extra: list[dict] = []
    checkpoint = ""
    log_off = log_path.stat().st_size if log_path.exists() else 0
    for q in queries:
        qid = q.get("query_id") or q.get("id") or "?"
        body = {"information_request": q["query"], "dialog": [], "project_name": args.repo,
                "blobs": {"checkpoint_id": checkpoint or None,
                          "added_blobs": names if (args.send_full_scope or not checkpoint) else [],
                          "deleted_blobs": []}}
        t0 = time.monotonic()
        err, formatted, status = "", "", {}
        try:
            resp = api.call("POST", "/agents/codebase-retrieval", body, timeout=args.query_timeout)
            formatted = resp.get("formatted_retrieval", "")
            checkpoint = resp.get("checkpoint_id") or checkpoint
            status = resp.get("retrieval_status") or {}
        except Exception as exc:  # noqa: BLE001
            err = str(exc)
        client_ms = int((time.monotonic() - t0) * 1000)
        text, log_off = read_new_log(log_path, log_off)
        server_ms = 0
        for line in text.splitlines():
            if '"ace search"' in line:  # BCE 日志为 JSON 行；msg=="ace search" 带服务端 duration_ms
                try:
                    server_ms = int(float(json.loads(line).get("duration_ms", 0)))
                except ValueError:
                    pass
        oce_fmt = bce_to_oce_formatted(formatted)
        top_paths, top1, ndcg = score_query(q, oce_fmt)
        rows.append(EvaluationRow(
            query_id=qid, category=q.get("category", "unknown"), difficulty=q.get("difficulty", 1),
            query=q["query"], expected_files=list(q["expected_files"]), top_paths=top_paths,
            formatted=oce_fmt, client_elapsed_ms=client_ms, server_elapsed_ms=server_ms,
            top1_score=top1, ndcg_score=ndcg, error=err,
        ))
        extra.append({"id": qid, "degraded": status.get("degraded"), "reranked": status.get("reranked"),
                      "broad": status.get("broad"), "missing_blobs": status.get("missing_blobs"),
                      "cached": status.get("cached")})
        log(f"{'x' if err else ('ok' if (top1 or ndcg) else 'miss')} {qid}: top1={top1} ndcg={ndcg:.3f} {client_ms}ms {err[:80]}")

    wall_s = time.monotonic() - wall0
    peak_mb, pg_peak_mb = sampler.finish()

    totals = compute_totals(rows)
    by_cat = {k: list(v) for k, v in compute_by_category(rows).items()}
    lat = [r.client_elapsed_ms for r in rows if not r.error]
    srv = [r.server_elapsed_ms for r in rows if not r.error and r.server_elapsed_ms]
    record = {
        "system": "bce", "mode": args.mode, "repo_name": args.repo, "repo_root": str(repo_root),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "query_count": len(rows),
        "score_pct": round(totals.score_pct, 2),
        "top1_total": totals.top1_total, "ndcg_total": round(totals.ndcg_total, 3),
        "by_category": by_cat,  # cat -> [题数, top1 命中数, ndcg 累加]（与 RunRecord 同形）
        "index": {"files": len(blobs), "uploaded": len(todo), "upload_errors": upload_errors,
                  "upload_s": round(upload_s, 2), "index_total_s": round(index_total_s, 2),
                  "chunks": vec["chunks"], "vectors_99pct_after_upload_s": vec.get("t99_s"), "vectors_timed_out": vec["timed_out"]},
        "latency_ms": {"client_p50": percentile(lat, 50), "client_p95": percentile(lat, 95),
                       "server_p50": percentile(srv, 50), "server_p95": percentile(srv, 95),
                       "first_query_ms": rows[0].client_elapsed_ms if rows else 0},
        "peak_rss_mb": round(peak_mb, 1), "postgres_peak_rss_mb_sum": round(pg_peak_mb, 1),
        "wall_seconds": round(wall_s, 1),
        "error_count": sum(1 for r in rows if r.error),
        "degraded_count": sum(1 for e in extra if e["degraded"]),
        "reranked_count": sum(1 for e in extra if e["reranked"]),
        "broad_count": sum(1 for e in extra if e["broad"]),
        "per_query": [{"id": r.query_id, "category": r.category, "top1": r.top1_score,
                       "ndcg": round(r.ndcg_score, 4), "client_ms": r.client_elapsed_ms,
                       "server_ms": r.server_elapsed_ms, "top_paths": r.top_paths,
                       "expected": r.expected_files, "error": r.error, **{k: v for k, v in e.items() if k != "id"}}
                      for r, e in zip(rows, extra)],
    }
    Path(args.out).write_text(json.dumps(record, ensure_ascii=False, indent=2))
    log(f"完成 score={record['score_pct']}% top1={record['top1_total']} ndcg={record['ndcg_total']} "
        f"p50={record['latency_ms']['client_p50']}ms 错误={record['error_count']} -> {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
