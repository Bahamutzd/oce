"""记录型转发代理：把 OCE 发往模型服务的请求原样转发到上游，并逐条记录文档数、计费量与费用响应头。

用法（测试机 oce-py 的 venv）：
    python rerank-proxy.py <上游根地址，如 https://api.moark.com> <本地端口> <日志文件.jsonl>
profile 的 rerank endpoint 写成 http://127.0.0.1:<端口>/v1/rerank 即可。每行日志：
    {"ts", "path", "docs", "inputs", "status", "ms", "unit_qty", "cost"}
用于确认 OCE 每次实际送去重排的候选数，以及按条数分档计费的平台（moark）每次收了多少钱。
"""
import json
import sys
import time

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.responses import Response
from starlette.routing import Route

UPSTREAM, PORT, LOG = sys.argv[1].rstrip("/"), int(sys.argv[2]), sys.argv[3]
client = httpx.AsyncClient(timeout=120)
FORWARD = ("authorization", "content-type", "accept")


async def forward(request):
    body = await request.body()
    try:
        payload = json.loads(body)
    except ValueError:
        payload = {}
    started = time.perf_counter()
    upstream = await client.post(
        UPSTREAM + request.url.path,
        content=body,
        headers={k: v for k, v in request.headers.items() if k.lower() in FORWARD},
    )
    record = {
        "ts": round(time.time(), 3),
        "path": request.url.path,
        "docs": len(payload.get("documents") or []),
        "inputs": len(payload["input"]) if isinstance(payload.get("input"), list) else int("input" in payload),
        "status": upstream.status_code,
        "ms": round((time.perf_counter() - started) * 1000),
        "unit_qty": upstream.headers.get("x-unit-quantity"),
        "cost": upstream.headers.get("x-inference-cost"),
    }
    with open(LOG, "a") as f:
        f.write(json.dumps(record) + "\n")
    return Response(upstream.content, status_code=upstream.status_code,
                    media_type=upstream.headers.get("content-type"))


app = Starlette(routes=[Route("/{path:path}", forward, methods=["POST"])])

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=PORT, log_level="warning")
