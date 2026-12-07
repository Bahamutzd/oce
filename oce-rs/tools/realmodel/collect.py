#!/usr/bin/env python3
"""汇总 /data/oce-bench/results/real-*/summary.json 为 Markdown 表（测试机上运行）。"""
import json
import pathlib

rows = []
for d in sorted(pathlib.Path("/data/oce-bench/results").glob("real-*-*-*")):
    f = d / "summary.json"
    if not f.exists():
        continue
    _, impl, *rest = d.name.split("-")
    mode = rest[-1]
    repo = "-".join(rest[:-1])
    s = json.loads(f.read_text())
    rows.append((repo, impl, mode, s))
print("| 基准 | 实现 | 模式 | score_pct | top1 | nDCG合计 | 耗时(s) | p50(ms) | p95(ms) | 峰值RSS(MB) | 错误 |")
print("|---|---|---|---|---|---|---|---|---|---|---|")
for repo, impl, mode, s in sorted(rows):
    print(f"| {repo} | {impl} | {mode} | {s['score_pct']:.2f} | {s['top1_total']} | {s['ndcg_total']} | "
          f"{s['wall_seconds']} | {s['retrieval_p50_ms']} | {s['retrieval_p95_ms']} | {s['peak_rss_mb']} | {s['errors']} |")
