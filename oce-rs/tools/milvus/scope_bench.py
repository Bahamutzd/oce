import json, time, random, urllib.request, sys, hashlib
B = "http://127.0.0.1:19530"


def call(p, body, timeout=300):
    r = urllib.request.Request(B + p, json.dumps(body).encode(), {"Content-Type": "application/json"})
    t = time.time()
    try:
        d = json.loads(urllib.request.urlopen(r, timeout=timeout).read())
    except Exception as e:
        return {"code": -1, "message": str(e)[:200]}, time.time() - t
    return d, time.time() - t


DIM = 1024
N = int(sys.argv[1]) if len(sys.argv) > 1 else 60000
PER = 3
NB = N // PER
C = "scope_bench"
random.seed(1)
blobs = [hashlib.sha256(str(i).encode()).hexdigest() for i in range(NB)]
print(call("/v2/vectordb/entities/query", {"collectionName": C, "filter": "", "outputFields": ["count(*)"]})[0])
q = [random.gauss(0, 1) for _ in range(DIM)]
print(NB)


def search(filt=None, params=None, limit=30, ef=512):
    b = {"collectionName": C, "data": [q], "annsField": "dense_vector", "limit": limit, "outputFields": ["blob_name"],
         "searchParams": {"metricType": "COSINE", "params": {"ef": max(ef, limit)}}}
    if filt:
        b["filter"] = filt
    if params:
        b["exprParams"] = params
    return call("/v2/vectordb/entities/search", b)


def trial(name, **kw):
    ts = []
    last = None
    for _ in range(3):
        d, t = search(**kw)
        ts.append(t)
        last = d
    ok = last.get("code")
    n = len(last.get("data", [])) if ok == 0 else last.get("message")
    print("%-34s code=%s n=%s  %s ms" % (name, ok, n, " ".join("%.0f" % (x * 1000) for x in ts)), flush=True)
    return last


print("base nofilter")
trial("nofilter limit30")
trial("nofilter limit1000 ef1000", limit=1000, ef=1000)
trial("nofilter limit16384", limit=16384, ef=16384)
for k in (1, 10, 100, 951, 5000, 20000):
    names = random.sample(blobs, min(k, len(blobs))) + [hashlib.sha256(("x%d" % i).encode()).hexdigest() for i in range(max(0, k - len(blobs)))]
    lit = "blob_name in [%s]" % ", ".join('"%s"' % b for b in names)
    trial("literal %d (%dKB)" % (k, len(lit) // 1024), filt=lit)
    trial("exprParams %d" % k, filt="blob_name in {names}", params={"names": names})
names = blobs + [hashlib.sha256(("y%d" % i).encode()).hexdigest() for i in range(10000)]
t = time.time()
res = []
for i in range(0, 20000, 1000):
    d, _ = search(filt="blob_name in {names}", params={"names": names[i:i + 1000]})
    res += d.get("data", [])
print("split 20x1000 exprParams total %.0f ms" % ((time.time() - t) * 1000))
