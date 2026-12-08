#!/usr/bin/env python3
"""llama-server /v1/rerank 的 sigmoid 代理。

llama-server 返回原始 logit（可为负），而 OCE 的 rerank 客户端把 relevance_score 当作 [0,1]
概率，并用 RERANK_MIN_SCORE（默认 0.05）过滤。代理把 logit 过 sigmoid 后原样转发其余字段。
用法: rerank_proxy.py <监听端口> <上游端口>
"""
import json
import math
import sys
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

UP = f"http://127.0.0.1:{sys.argv[2]}"


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        try:
            self._send(200, urllib.request.urlopen(UP + self.path, timeout=10).read())
        except Exception as e:  # noqa: BLE001
            self._send(503, json.dumps({"error": str(e)}).encode())

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        req = urllib.request.Request(UP + self.path, raw, {"Content-Type": "application/json"})
        try:
            data = json.loads(urllib.request.urlopen(req, timeout=600).read())
            for r in data.get("results", []):
                s = r.get("relevance_score")
                if s is not None:
                    r["relevance_score"] = 1.0 / (1.0 + math.exp(-max(-60.0, min(60.0, s))))
            self._send(200, json.dumps(data).encode())
        except Exception as e:  # noqa: BLE001
            self._send(502, json.dumps({"error": str(e)}).encode())


ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
