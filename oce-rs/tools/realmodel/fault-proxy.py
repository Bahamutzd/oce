"""故障注入代理：挡在模型服务（如 oce-fake-model）前面扮演一个「渠道」，用来在真实服务上验证模型分组的
负载均衡与故障切换。逐条记录收到的请求，便于统计各渠道分到的量。

用法（测试机 oce-py 的 venv）：
    python fault-proxy.py <上游根地址> <本地端口> <日志.jsonl> [--rpm N] [--fail-rate P] [--down] [--delay-ms N]
                          [--max-items N]
- --rpm N：按 60 秒滑动窗口统计，超过 N 次的请求直接返回 429（带 Retry-After: 1）；
- --fail-rate P：以概率 P 返回 500（随机种子固定，结果可复现）；
- --down：所有请求返回 503（模拟渠道整体不可用）；
- --delay-ms N：转发前固定等待 N 毫秒（模拟慢渠道）；
- --max-items N：嵌入 input 条数或重排 documents 数超过 N 时返回 400（模拟单请求条数上限）。
每行日志：{"ts", "path", "items", "status", "ms"}。
"""
import argparse
import asyncio
import collections
import json
import random
import time

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

ap = argparse.ArgumentParser()
ap.add_argument("upstream")
ap.add_argument("port", type=int)
ap.add_argument("log")
ap.add_argument("--rpm", type=int, default=0)
ap.add_argument("--fail-rate", type=float, default=0.0)
ap.add_argument("--down", action="store_true")
ap.add_argument("--delay-ms", type=int, default=0)
ap.add_argument("--max-items", type=int, default=0)
args = ap.parse_args()

UPSTREAM = args.upstream.rstrip("/")
client = httpx.AsyncClient(timeout=120)
window: collections.deque = collections.deque()
rng = random.Random(args.port)


def log(record):
    with open(args.log, "a") as f:
        f.write(json.dumps(record) + "\n")


async def forward(request):
    started = time.perf_counter()
    body = await request.body()
    try:
        payload = json.loads(body)
    except ValueError:
        payload = {}
    items = len(payload.get("documents") or []) or (
        len(payload["input"]) if isinstance(payload.get("input"), list) else int("input" in payload)
    )
    now = time.monotonic()

    def done(status):
        log({"ts": round(time.time(), 3), "path": request.url.path, "items": items, "status": status,
             "ms": round((time.perf_counter() - started) * 1000)})

    if args.down:
        done(503)
        return JSONResponse({"error": {"message": "channel down"}}, status_code=503)
    if args.max_items and items > args.max_items:
        done(400)
        return JSONResponse({"error": {"message": f"too many items: {items} > {args.max_items}"}}, status_code=400)
    if args.rpm:
        while window and now - window[0] > 60:
            window.popleft()
        if len(window) >= args.rpm:
            done(429)
            return JSONResponse({"error": {"message": "rate limited"}}, status_code=429, headers={"Retry-After": "1"})
        window.append(now)
    if args.fail_rate and rng.random() < args.fail_rate:
        done(500)
        return JSONResponse({"error": {"message": "injected failure"}}, status_code=500)
    if args.delay_ms:
        await asyncio.sleep(args.delay_ms / 1000)
    upstream = await client.post(UPSTREAM + request.url.path, content=body,
                                 headers={"content-type": "application/json"})
    done(upstream.status_code)
    return Response(upstream.content, status_code=upstream.status_code,
                    media_type=upstream.headers.get("content-type"))


app = Starlette(routes=[Route("/{path:path}", forward, methods=["POST"])])

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")
