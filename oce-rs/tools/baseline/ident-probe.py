#!/usr/bin/env python3
"""对已启动的服务发送自定义问句（含/不含代码线索），统计服务端检索耗时与服务进程 RSS。

用法: ident-probe.py <oce_bench.db> <端口> <服务 pid> <问句文件（每行一条）> [重复次数=9]
scope = oce_bench.db 里全部 blob（相当于整仓检索）。输出每条问句的服务端耗时 p50/p95（codebase_retrieval_elapsed_ms）、
返回的片段数、前 3 个路径，以及检索前/后的 RSS。
"""
import json
import sqlite3
import os
import sys
import time
import urllib.request


def rss_mb(pid):
    for line in open(f"/proc/{pid}/status"):
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) // 1024
    return 0


def main():
    db, port, pid, qfile = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
    repeat = int(sys.argv[5]) if len(sys.argv) > 5 else 9
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    blobs = [r[0] for r in con.execute("select blob_name from blobs")]
    queries = [l.strip() for l in open(qfile, encoding="utf-8") if l.strip()]
    # 等过后台 malloc_trim 的一个检查周期（默认 10 秒）再读 RSS，看的是真正的常驻而不是分配器暂存。
    settle = float(os.environ.get("SETTLE_SECS", "15"))
    time.sleep(settle)
    print(f"scope={len(blobs)} blobs, 查询 {len(queries)} 条 x {repeat}; RSS 开始(静置 {settle:.0f}s) {rss_mb(pid)} MB")

    def call(q):
        body = json.dumps({"information_request": q, "blobs": {"added_blobs": blobs}}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/agents/codebase-retrieval",
            data=body,
            headers={"Content-Type": "application/json", "Authorization": "Bearer sk-oce-baseline"},
        )
        return json.load(urllib.request.urlopen(req, timeout=120))

    all_times = []
    for q in queries:
        times, last = [], None
        for _ in range(repeat):
            last = call(q)
            times.append(last["codebase_retrieval_elapsed_ms"])
        times.sort()
        all_times.extend(times)
        text = last["formatted_retrieval"]
        paths = [l[6:] for l in text.splitlines() if l.startswith("Path: ")]
        notice = "[提示]" in text.splitlines()[0]
        print(
            f"p50={times[len(times)//2]:>4}ms p95={times[int(len(times)*0.95)]:>4}ms 片段={len(paths):>2} "
            f"{'提示' if notice else '    '} {q[:34]!r} -> {paths[:3]}"
        )
    all_times.sort()
    time.sleep(settle)
    print(f"总体 p50={all_times[len(all_times)//2]}ms p95={all_times[int(len(all_times)*0.95)]}ms; RSS 结束 {rss_mb(pid)} MB")


if __name__ == "__main__":
    main()
