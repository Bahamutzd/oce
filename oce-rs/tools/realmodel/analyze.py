#!/usr/bin/env python3
"""按题目类别对比两版 Top-1 / nDCG，并列出两版结果不同的题（测试机上运行）。

用法: analyze.py <repo> [mode]     # mode 默认 embed 与 rerank 各出一份
"""
import glob
import json
import sys
from collections import defaultdict

ROOT = "/data/oce-bench/results"


def load(impl, repo, mode):
    fs = glob.glob(f"{ROOT}/real-{impl}-{repo}-{mode}/runs/**/*.json", recursive=True)
    return {q["query_id"]: q for q in json.load(open(fs[0]))["per_query"]} if fs else None


def main():
    repo = sys.argv[1]
    modes = sys.argv[2:] or ["embed", "rerank"]
    for mode in modes:
        py, rs = load("python", repo, mode), load("rust", repo, mode)
        if not py or not rs:
            print(f"## {repo}/{mode}: 缺少结果\n")
            continue
        cat = defaultdict(lambda: [0, 0, 0.0, 0.0, 0])
        for qid, p in py.items():
            r = rs[qid]
            c = cat[p["category"]]
            c[0] += p["top1_score"]; c[1] += r["top1_score"]
            c[2] += p["ndcg_score"]; c[3] += r["ndcg_score"]; c[4] += 1
        print(f"## {repo} / {mode}：按类别（Python | Rust）\n")
        print("| 类别 | 题数 | Top1 py | Top1 rs | nDCG py | nDCG rs |\n|---|---|---|---|---|---|")
        for k, c in sorted(cat.items()):
            print(f"| {k} | {c[4]} | {c[0]} | {c[1]} | {c[2]:.2f} | {c[3]:.2f} |")
        print("\n两版 Top-1 不同的题（py→rs）：\n")
        for qid in sorted(py):
            p, r = py[qid], rs[qid]
            if p["top1_score"] != r["top1_score"]:
                print(f"- {qid} [{p['category']}] {p['query'][:60]} 期望={p['expected_files'][:2]}\n"
                      f"    py top3={p['top_paths'][:3]}\n    rs top3={r['top_paths'][:3]}")
        print()


main()
