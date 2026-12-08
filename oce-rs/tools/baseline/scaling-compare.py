"""对比多个 run-scaling.sh 结果目录（同一标签的多个目录取中位数，用于 A/B 交替多次）。

用法: python3 scaling-compare.py A=dirA1,dirA2,dirA3 B=dirB1,dirB2,dirB3
输出 markdown：每个（限制 × 语料 × 并发 × 方式）一行，列出各标签的 p50/p95/p99/qps 中位数；
再输出索引耗时（秒）与 files/s 的中位数。
"""
import glob, json, os, re, statistics, sys

def load(dirs):
    search, index = {}, {}
    for d in dirs:
        for f in glob.glob(d + "/*/*.json"):
            m = re.match(r"(.*)-c(\d+)(?:-r\d+)?\.json$", os.path.basename(f))
            if not m:
                continue
            try:
                j = json.load(open(f))
            except Exception:
                continue
            limit, label, conc = os.path.basename(os.path.dirname(f)), m.group(1), int(m.group(2))
            for s in j.get("search", []):
                search.setdefault((limit, label, conc, s["mode"]), []).append(s)
            if j.get("index"):
                index.setdefault((limit, label), []).append(j["index"])
    return search, index

def med(v):
    return statistics.median(v) if v else float("nan")

tags = []
for a in sys.argv[1:]:
    tag, dirs = a.split("=", 1)
    tags.append((tag, load(dirs.split(","))))
keys = sorted(set().union(*[set(t[1][0]) for t in tags]))
print("| 限制 | 语料 | 并发 | 方式 | " + " | ".join(f"{t} p50/p95/p99, qps" for t, _ in tags) + " |")
print("|---|---|---|---|" + "---|" * len(tags))
for k in keys:
    cells = []
    for _, (s, _) in tags:
        v = s.get(k)
        cells.append("-" if not v else
                     f"{med([x['p50_ms'] for x in v]):.1f} / {med([x['p95_ms'] for x in v]):.1f} / {med([x['p99_ms'] for x in v]):.1f}, {med([x['qps'] for x in v]):.1f}")
    print(f"| {k[0]} | {k[1]} | {k[2]} | {k[3]} | " + " | ".join(cells) + " |")
print("\n索引（耗时 s / files/s，中位数）：\n")
print("| 限制 | 语料 | " + " | ".join(t for t, _ in tags) + " |")
print("|---|---|" + "---|" * len(tags))
ikeys = sorted(set().union(*[set(t[1][1]) for t in tags]))
for k in ikeys:
    cells = []
    for _, (_, i) in tags:
        v = i.get(k)
        cells.append("-" if not v else f"{med([x['elapsed_s'] for x in v]):.1f} / {med([x['files_per_s'] for x in v]):.1f} (n={len(v)})")
    print(f"| {k[0]} | {k[1]} | " + " | ".join(cells) + " |")
