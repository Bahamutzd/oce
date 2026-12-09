#!/usr/bin/env python3
"""通过 stdio 驱动一个 MCP server（oce-client-mcp，Python 版或 Rust 版均可），用于两版对照。

流程：initialize → tools/list → 反复调用 codebase-retrieval 直到 status=ready（记录首次就绪耗时）→
依次检索各查询 → 静置后采样进程 RSS → 关闭 stdin 让进程退出。结果以 JSON 打印到 stdout。

用法：mcp-drive.py --queries q.json -- <server 命令及参数...>
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time


def rss_mb(pid: int) -> float:
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return round(int(line.split()[1]) / 1024, 1)
    return 0.0


def proc_stats(pid: int) -> dict:
    """VmRSS / RssAnon（MB）与线程数。"""
    out = {"rss_mb": 0.0, "anon_mb": 0.0, "threads": 0}
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            key, _, value = line.partition(":")
            if key == "VmRSS":
                out["rss_mb"] = round(int(value.split()[0]) / 1024, 1)
            elif key == "RssAnon":
                out["anon_mb"] = round(int(value.split()[0]) / 1024, 1)
            elif key == "Threads":
                out["threads"] = int(value.split()[0])
    return out


def tree_rss_mb(pid: int) -> float:
    """进程及其子进程的 RSS 之和（uv/python 启动器可能多一层进程）。"""
    total = rss_mb(pid)
    try:
        out = subprocess.run(["pgrep", "-P", str(pid)], capture_output=True, text=True).stdout
    except OSError:
        return total
    for child in out.split():
        total += tree_rss_mb(int(child))
    return round(total, 1)


class Session:
    def __init__(self, cmd: list[str]) -> None:
        self.proc = subprocess.Popen(
            cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=sys.stderr, text=True, bufsize=1
        )
        self.next_id = 0

    def send(self, method: str, params: dict | None = None, notify: bool = False) -> dict | None:
        msg: dict = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            msg["params"] = params
        if not notify:
            self.next_id += 1
            msg["id"] = self.next_id
        assert self.proc.stdin is not None and self.proc.stdout is not None
        self.proc.stdin.write(json.dumps(msg) + "\n")
        self.proc.stdin.flush()
        if notify:
            return None
        while True:
            line = self.proc.stdout.readline()
            if not line:
                raise RuntimeError(f"server closed stdout while waiting for {method}")
            reply = json.loads(line)
            if reply.get("id") == self.next_id:
                return reply

    def call(self, query: str) -> dict:
        reply = self.send("tools/call", {"name": "codebase-retrieval", "arguments": {"information_request": query}})
        assert reply is not None
        result = reply.get("result") or {}
        payload = result.get("structuredContent")
        if payload is None:
            text = "".join(c.get("text", "") for c in result.get("content", []))
            try:
                payload = json.loads(text)
            except ValueError:
                payload = {"status": "error", "error": text}
        return payload


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--queries", required=True)
    parser.add_argument("--ready-timeout", type=float, default=1800)
    parser.add_argument("--settle", type=float, default=5.0)
    parser.add_argument("--samples", default="", help="建完索引后额外采样的时间点（秒，逗号分隔），如 10,60")
    parser.add_argument("--repeat", type=int, default=1, help="每个查询重复检索的次数（用于连续检索后的内存）")
    parser.add_argument("cmd", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    cmd = args.cmd[1:] if args.cmd and args.cmd[0] == "--" else args.cmd
    queries = json.load(open(args.queries))
    t0 = time.monotonic()
    s = Session(cmd)
    s.send("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                          "clientInfo": {"name": "oce-e2e", "version": "0"}})
    s.send("notifications/initialized", notify=True)
    s.send("tools/list")
    startup_rss = tree_rss_mb(s.proc.pid)
    status, payload = "indexing", {}
    while time.monotonic() - t0 < args.ready_timeout:
        payload = s.call(queries[0])
        status = payload.get("status", "error")
        if status != "indexing":
            break
        time.sleep(1.0)
    ready_s = round(time.monotonic() - t0, 1)
    peak_after_index = tree_rss_mb(s.proc.pid)
    samples = {"after_index": proc_stats(s.proc.pid)}
    t_ready = time.monotonic()
    for point in [float(x) for x in args.samples.split(",") if x.strip()]:
        time.sleep(max(0.0, t_ready + point - time.monotonic()))
        samples[f"idle_{int(point)}s"] = proc_stats(s.proc.pid)
    results = {}
    lat = []
    for _ in range(max(1, args.repeat)):
        for q in queries:
            q0 = time.monotonic()
            p = s.call(q)
            lat.append(round((time.monotonic() - q0) * 1000))
            results[q] = p.get("formatted_retrieval") if p.get("status") == "ready" else p
    samples["after_queries"] = proc_stats(s.proc.pid)
    time.sleep(args.settle)
    idle_rss = tree_rss_mb(s.proc.pid)
    assert s.proc.stdin is not None
    s.proc.stdin.close()
    try:
        s.proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        s.proc.kill()
    json.dump({"status": status, "ready_seconds": ready_s, "startup_rss_mb": startup_rss,
               "rss_after_index_mb": peak_after_index, "idle_rss_mb": idle_rss,
               "query_ms": lat, "samples": samples, "results": results, "first_payload": {k: v for k, v in payload.items() if k != "formatted_retrieval"}},
              sys.stdout, ensure_ascii=False)
    return 0 if status == "ready" else 1


if __name__ == "__main__":
    raise SystemExit(main())
