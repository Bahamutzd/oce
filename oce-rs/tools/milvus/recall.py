import json, urllib.request, random, sys
import numpy as np
B = "http://127.0.0.1:19530"
C = sys.argv[1]


def call(p, body):
    r = urllib.request.Request(B + p, json.dumps(body).encode(), {"Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(r, timeout=300).read())


rows = []
off = 0
while True:
    d = call("/v2/vectordb/entities/query", {"collectionName": C, "filter": "", "outputFields": ["chunk_id", "blob_name", "dense_vector"], "limit": 2000, "offset": off})["data"]
    if not d:
        break
    rows += d
    off += len(d)
print("rows", len(rows))
ids = [r["chunk_id"] for r in rows]
M = np.array([r["dense_vector"] for r in rows], dtype=np.float32)
M /= np.linalg.norm(M, axis=1, keepdims=True)
random.seed(3)
qs = random.sample(range(len(rows)), 100)
for ef in (64, 512, 2048):
    rec = []
    for qi in qs:
        # 加扰动，避免查询点恰好在库里（总是自身排第一）
        q = M[qi] + np.random.default_rng(qi).normal(0, 0.02, M.shape[1]).astype(np.float32)
        q /= np.linalg.norm(q)
        exact = set(np.argsort(-(M @ q))[:30])
        d = call("/v2/vectordb/entities/search", {"collectionName": C, "data": [q.tolist()], "annsField": "dense_vector", "limit": 30,
                 "outputFields": ["chunk_id"], "searchParams": {"metricType": "COSINE", "params": {"ef": ef}}})["data"]
        got = {ids.index(x["chunk_id"]) for x in d}
        rec.append(len(got & exact) / 30)
    print("ef", ef, "recall@30 = %.4f" % (sum(rec) / len(rec)))
