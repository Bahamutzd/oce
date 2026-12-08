#!/usr/bin/env python3
"""质量实验对比（测试机上运行）：按类别对比两次结果，并列出 Top-1 变化的题。

用法: qcmp.py <结果目录A> <结果目录B> [-v]    # 目录形如 /data/oce-bench/results/q-base-flask-rerank
单目录: qcmp.py <结果目录>                      # 只打印按类别汇总
"""
import glob
import json
import sys
from collections import defaultdict


def load(path):
    fs = glob.glob(f"{path}/runs/**/*.json", recursive=True)
    rec = json.load(open(fs[0]))
    return rec, {q["query_id"]: q for q in rec["per_query"]}


def by_cat(rows):
    cat = defaultdict(lambda: [0, 0.0, 0])
    for q in rows.values():
        c = cat[q["category"]]
        c[0] += q["top1_score"]
        c[1] += q["ndcg_score"]
        c[2] += 1
    return cat


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("-")]
    verbose = "-v" in sys.argv
    ra, a = load(args[0])
    cat_a = by_cat(a)
    if len(args) == 1:
        print(f"score={ra['score_pct']:.2f} top1={ra['top1_total']} ndcg={ra['ndcg_total']:.2f}")
        for k, c in sorted(cat_a.items()):
            print(f"| {k} | {c[0]} | {c[1]:.2f} |")
        return
    rb, b = load(args[1])
    cat_b = by_cat(b)
    print(f"A score={ra['score_pct']:.2f} top1={ra['top1_total']} ndcg={ra['ndcg_total']:.2f}")
    print(f"B score={rb['score_pct']:.2f} top1={rb['top1_total']} ndcg={rb['ndcg_total']:.2f}")
    print("| 类别 | Top1 A | Top1 B | nDCG A | nDCG B |\n|---|---|---|---|---|")
    for k in sorted(cat_a):
        ca, cb = cat_a[k], cat_b[k]
        print(f"| {k} | {ca[0]} | {cb[0]} | {ca[1]:.2f} | {cb[1]:.2f} |")
    print()
    for qid in sorted(a):
        qa, qb = a[qid], b.get(qid)
        if not qb:
            continue
        if qa["top1_score"] != qb["top1_score"] or (verbose and abs(qa["ndcg_score"] - qb["ndcg_score"]) > 0.05):
            tag = "+" if qb["top1_score"] > qa["top1_score"] else ("-" if qb["top1_score"] < qa["top1_score"] else "~")
            print(f"{tag} {qid} [{qa['category']}] {qa['query'][:50]} 期望={qa['expected_files'][:2]}\n"
                  f"    A={qa['top_paths'][:3]}\n    B={qb['top_paths'][:3]}")


main()
