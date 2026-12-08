"""探测 OpenAI 兼容嵌入服务的限制：单请求条数/长度上限，以及不同并发下持续压测的吞吐与 429。

用法（凭据只从环境变量读，不打印）:
  python probe-embed-limits.py <base_url> <model> <api_key_env> [--dims N] [--seconds 40] [--conc 4,8,16]
                               [--extra '{"input_type": "passage"}'] [--batches 16,32,64,128] [--lengths 2000,8000,32000]
输入取自 /data/oce-bench/corpora/openidea 的源码片段（每条约 1500 字符），贴近建索引时的真实负载。
"""
import argparse, asyncio, collections, json, os, pathlib, random, time

import httpx

ap = argparse.ArgumentParser()
ap.add_argument("base"); ap.add_argument("model"); ap.add_argument("key_env")
ap.add_argument("--dims", type=int, default=1024)
ap.add_argument("--seconds", type=float, default=40)
ap.add_argument("--conc", default="4,8,16")
ap.add_argument("--batch", type=int, default=16)
ap.add_argument("--extra", default="{}", help="额外请求字段（JSON），如非对称模型的 input_type")
ap.add_argument("--batches", default="16,32,64,128")
ap.add_argument("--lengths", default="2000,8000,32000")
args = ap.parse_args()
key = os.environ[args.key_env]
url = args.base.rstrip("/") + "/embeddings"
headers = {"Authorization": f"Bearer {key}"}

root = pathlib.Path("/data/oce-bench/corpora/openidea")
snips = []
for p in sorted(root.rglob("*.rs"))[:400] + sorted(root.rglob("*.ts"))[:400]:
    try:
        t = p.read_text()
    except Exception:
        continue
    for i in range(0, min(len(t), 6000), 1500):
        s = t[i:i + 1500]
        if len(s) > 500:
            snips.append(s)
random.seed(1)
random.shuffle(snips)


def body(texts):
    b = {"model": args.model, "input": texts, "encoding_format": "float"}
    if args.dims:
        b["dimensions"] = args.dims
    b.update(json.loads(args.extra))
    return b


async def one(client, texts):
    t0 = time.perf_counter()
    try:
        r = await client.post(url, json=body(texts), headers=headers)
        dt = time.perf_counter() - t0
        tok = 0
        if r.status_code == 200:
            tok = (r.json().get("usage") or {}).get("total_tokens") or 0
            return r.status_code, dt, tok, ""
        return r.status_code, dt, 0, r.text[:200]
    except Exception as e:  # 超时/连接错误
        return -1, time.perf_counter() - t0, 0, type(e).__name__


async def main():
    async with httpx.AsyncClient(timeout=120) as c:
        # 1) 单请求条数上限
        for n in map(int, filter(None, args.batches.split(","))):
            s, dt, tok, err = await one(c, snips[:n])
            print(f"batch={n:<4} HTTP {s} {dt:.2f}s tokens={tok} {err}")
        # 2) 单条长度（约 2k / 8k / 32k 字符）
        for n in map(int, filter(None, args.lengths.split(","))):
            text = "\n".join(snips)[:n]
            s, dt, tok, err = await one(c, [text])
            print(f"chars={n:<6} HTTP {s} {dt:.2f}s tokens={tok} {err}")
        # 3) 持续压测
        for conc in map(int, filter(None, args.conc.split(","))):
            stats = collections.Counter(); lat = []; tokens = 0; errs = collections.Counter()
            stop = time.perf_counter() + args.seconds
            idx = 0

            async def worker():
                nonlocal idx, tokens
                while time.perf_counter() < stop:
                    i = idx; idx += args.batch
                    texts = [snips[(i + k) % len(snips)] for k in range(args.batch)]
                    s, dt, tok, err = await one(c, texts)
                    stats[s] += 1; tokens += tok
                    if s == 200:
                        lat.append(dt)
                    else:
                        errs[err[:120]] += 1
                        await asyncio.sleep(1)
            t0 = time.perf_counter()
            await asyncio.gather(*(worker() for _ in range(conc)))
            el = time.perf_counter() - t0
            lat.sort()
            p50 = lat[len(lat) // 2] if lat else 0
            print(f"conc={conc:<3} {el:.0f}s 状态={dict(stats)} 成功请求/分={stats[200] / el * 60:.0f} "
                  f"tokens/分={tokens / el * 60:,.0f} 条/秒={stats[200] * args.batch / el:.1f} p50={p50:.2f}s")
            for e, n in errs.most_common(3):
                print(f"    错误×{n}: {e}")
            await asyncio.sleep(10)


asyncio.run(main())
