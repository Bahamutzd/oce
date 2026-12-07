"""真实模型下测索引耗时：与 oce bench 相同的文件集合，逐批上传（个人模式同步嵌入，上传完成即索引完成）。"""
import sys, time, httpx
from pathlib import Path
from oce.bench.blobs import iter_source_blobs, make_batches

base, repo = sys.argv[1], sys.argv[2]
blobs = list(iter_source_blobs(Path("/data/oce-bench/corpora") / repo))
headers = {"Authorization": "Bearer sk-oce-baseline"}
t0 = time.perf_counter()
names = []
with httpx.Client(base_url=base, headers=headers, timeout=600) as c:
    for batch in make_batches(blobs):
        r = c.post("/batch-upload", json={"blobs": [{"path": b.path, "content": b.content} for b in batch]})
        r.raise_for_status()
        names += r.json()["blob_names"]
    upload = time.perf_counter() - t0
    while True:
        s = c.post("/agents/blob-status", json={"blobs": {"added_blobs": names}}).json()
        if not s["unknown_blob_names"] and not s["nonindexed_blob_names"]:
            break
        time.sleep(0.5)
print(f"{repo}: files={len(names)} upload_s={upload:.1f} indexed_s={time.perf_counter() - t0:.1f}")
