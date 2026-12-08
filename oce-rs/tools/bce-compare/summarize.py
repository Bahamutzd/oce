#!/usr/bin/env python3
"""把 results/*.json 汇总成 Markdown 表。用法: python3 summarize.py results/*.json"""
import json, sys
print("| 语料 | 模式 | 得分% | Top-1 | nDCG | 索引总耗时(s) | 上传(s) | 检索 p50/p95(ms) | 服务端 p50/p95(ms) | BCE 峰值 RSS(MB) | 降级/重排/宽泛 | 错误 |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|")
for p in sys.argv[1:]:
    d = json.load(open(p)); i, l = d["index"], d["latency_ms"]
    print(f"| {d['repo_name']} | {d['mode']} | {d['score_pct']} | {d['top1_total']}/{d['query_count']} | {d['ndcg_total']} | "
          f"{i['index_total_s']} | {i['upload_s']} | {l['client_p50']:.0f}/{l['client_p95']:.0f} | {l['server_p50']:.0f}/{l['server_p95']:.0f} | "
          f"{d['peak_rss_mb']} | {d['degraded_count']}/{d['reranked_count']}/{d['broad_count']} | {d['error_count']} |")
