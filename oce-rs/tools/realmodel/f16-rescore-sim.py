"""模拟「精排副本改 f16」对检索的影响（离线，不改服务端代码）。

读取真实模型建好的嵌入式向量库（f32），按服务端内核的流程分别用 f32 与 f16 精排，比较：
分数误差、dense 召回 top-30 / top-10 排序变化，以及仅用 dense 结果时的评测得分（Top-1、nDCG@10，
复用 oce.bench.scoring）。与线上一致：≥2048 行时先 int8 粗排取 max(10k,100) 个候选（int8 由 f32 原向量量化，
两种方案相同），再精排；行数不足时全量精排（f16 方案下直接扫 f16）。查询向量用真实模型在线嵌入（带 Qwen3 查询指令）。

用法: python f16-rescore-sim.py <向量库 oce_bench_milvus.db> <数据集 jsonl> [top_k=30]
凭据：环境变量 EMBED_API_KEY（只读取，不打印）。
"""
import json, os, sqlite3, sys
import httpx
import numpy as np
from oce.bench.scoring import ndcg_at_k, path_matches

DB, DATASET = sys.argv[1], sys.argv[2]
K = int(sys.argv[3]) if len(sys.argv) > 3 else 30
INSTR = ("Instruct: Given a natural language question about a source code repository, "
         "retrieve the code file or snippet that implements or answers it\nQuery: ")

rows = sqlite3.connect(DB).execute("SELECT chunk_id, path, vector FROM chunks ORDER BY chunk_id").fetchall()
ids = [r[0] for r in rows]
paths = [r[1] for r in rows]
docs = np.stack([np.frombuffer(r[2], dtype="<f4") for r in rows]).astype(np.float32)
docs /= np.linalg.norm(docs, axis=1, keepdims=True).astype(np.float32)
docs16 = docs.astype(np.float16).astype(np.float32)          # f16 精排副本（读回 f32 计算）

def quantize(m):
    mx = np.abs(m).max(axis=-1, keepdims=True)
    inv = np.where(mx > 0, 127.0 / mx, 0).astype(np.float32)
    y = m * inv
    q = np.clip(np.trunc(y + np.copysign(0.5, y)), -127, 127).astype(np.int32)
    return q, (mx / 127.0).astype(np.float32)

dq, ds = quantize(docs)
queries = [json.loads(l) for l in open(DATASET) if l.strip()]
key = os.environ["EMBED_API_KEY"]
qv = []
for i in range(0, len(queries), 16):
    batch = [INSTR + q["query"] for q in queries[i:i + 16]]
    r = httpx.post("https://api.siliconflow.cn/v1/embeddings", timeout=60,
                   headers={"Authorization": f"Bearer {key}"},
                   json={"model": "Qwen/Qwen3-Embedding-0.6B", "input": batch, "dimensions": 1024, "encoding_format": "float"})
    r.raise_for_status()
    qv += [d["embedding"] for d in sorted(r.json()["data"], key=lambda d: d["index"])]
qv = np.asarray(qv, dtype=np.float32)
qv /= np.linalg.norm(qv, axis=1, keepdims=True).astype(np.float32)

order = np.argsort(np.array(ids, dtype=object))  # 同分按主键升序：用 lexsort 的次键
rank_of_id = np.empty(len(ids), dtype=np.int64); rank_of_id[order] = np.arange(len(ids))

def topk(cands, scores, k):
    idx = np.lexsort((rank_of_id[cands], -scores))[:k]   # 分数降序、主键升序
    return cands[idx], scores[idx]

def dense_paths(sel):
    seen, out = set(), []
    for c in sel:
        if paths[c] not in seen:
            seen.add(paths[c]); out.append(paths[c])
    return out

n = len(ids)
cap = max(10 * K, 100)
stat = dict(same_top30=0, same_top10=0, moved30=0, set_diff30=0, same_top1=0)
errs, gaps = [], []
score = {"f32": [0, 0.0], "f16": [0, 0.0]}
for q, item in zip(qv, queries):
    if n >= 2048:
        coarse = (dq @ quantize(q[None, :])[0][0]).astype(np.float32) * ds[:, 0] * quantize(q[None, :])[1][0, 0]
        cands = np.lexsort((rank_of_id, -coarse))[:cap]
    else:
        cands = np.arange(n)
    s32 = docs[cands] @ q
    s16 = docs16[cands] @ q
    errs.append(np.abs(s16 - s32))
    a, sa = topk(cands, s32, K)
    b, _ = topk(cands, s16, K)
    gaps.append(np.diff(-sa))
    stat["same_top30"] += int(np.array_equal(a, b))
    stat["same_top10"] += int(np.array_equal(a[:10], b[:10]))
    stat["same_top1"] += int(a[0] == b[0])
    stat["moved30"] += int((a != b).sum())
    stat["set_diff30"] += len(set(a) - set(b))
    exp = item["expected_files"]
    for name, sel in (("f32", a), ("f16", b)):
        top = dense_paths(sel)[:10]
        score[name][0] += int(bool(top) and any(path_matches(top[0], e) for e in exp))
        score[name][1] += ndcg_at_k(top, exp)

e = np.concatenate(errs); g = np.concatenate(gaps)
m = len(queries)
print(f"{os.path.basename(os.path.dirname(DB))}: {n} 行, {m} 题, 精排{'于 int8 粗排 ' + str(cap) + ' 候选' if n >= 2048 else '为全量扫描'}")
print(f"  分数误差 |f16-f32|: 平均 {e.mean():.2e}, 中位 {np.median(e):.2e}, p99 {np.percentile(e, 99):.2e}, 最大 {e.max():.2e}")
print(f"  f32 top-30 相邻分差: 中位 {np.median(g):.2e}, 小于 2e-4 的占 {100 * (g < 2e-4).mean():.1f}%")
print(f"  dense top-30 完全一致 {stat['same_top30']}/{m} 题, top-10 一致 {stat['same_top10']}/{m}, top-1 一致 {stat['same_top1']}/{m}; "
      f"位置变化共 {stat['moved30']} 个（{stat['moved30'] / (m * K) * 100:.2f}%），进出 top-30 的 chunk 共 {stat['set_diff30']} 个")
for name in ("f32", "f16"):
    t1, nd = score[name]
    print(f"  仅 dense 的评测得分 {name}: Top-1 {t1}/{m}, nDCG@10 合计 {nd:.3f}, score_pct {50 * t1 / m + 50 * nd / m:.3f}")
