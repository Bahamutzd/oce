#!/usr/bin/env bash
# 在测试机上启动 fake-model 与 Rust 版 OCE（个人模式），用于跑契约测试。
# 用法：start-rust-oce.sh start | stop
# 产物：$STATE/pids、普通实例 http://127.0.0.1:$PORT、热改实例 http://127.0.0.1:$HOT_PORT
set -euo pipefail
OCE_BIN="${OCE_BIN:-/data/oce-bench/bin/oce}"
FAKE="${FAKE:-/data/oce-bench/bin/oce-fake-model}"
STATE="${STATE:-/tmp/oce-contract-rust}"
FAKE_PORT="${FAKE_PORT:-18991}"
PORT="${PORT:-18987}"
HOT_PORT="${HOT_PORT:-18995}"
KEY="${OCE_CONTRACT_API_KEY:-test-key}"

case "${1:-start}" in
start)
  rm -rf "$STATE"
  mkdir -p "$STATE"
  : > "$STATE/pids"
  "$FAKE" --listen "127.0.0.1:$FAKE_PORT" > "$STATE/fake.log" 2>&1 &
  echo $! >> "$STATE/pids"
  start_oce() { # <port> <data-dir> <log> [额外 env...]
    local port="$1" dir="$2" log="$3"; shift 3
    mkdir -p "$dir"
    (cd "$STATE" && exec env API_KEY="$KEY" OCE_DISABLE_DOTENV=1 \
      EMBED_ENDPOINT="http://127.0.0.1:$FAKE_PORT/v1/embeddings" EMBED_API_KEY=fake-embed-key \
      RERANK_ENDPOINT="http://127.0.0.1:$FAKE_PORT/v1/rerank" RERANK_API_KEY=fake-rerank-key \
      RETRIEVAL_INTENT_PROVIDER_ENABLED=false "$@" \
      "$OCE_BIN" -v serve --data-dir "$dir" --host 127.0.0.1 --port "$port" > "$log" 2>&1) &
    echo $! >> "$STATE/pids"
  }
  start_oce "$PORT" "$STATE/data" "$STATE/oce.log"
  start_oce "$HOT_PORT" "$STATE/data-hot" "$STATE/oce-hot.log" OCE_BENCH_HOT_CONFIG=allow
  for p in "$PORT" "$HOT_PORT"; do
    for _ in $(seq 60); do curl -fs "http://127.0.0.1:$p/health" >/dev/null && break; sleep 0.5; done
    curl -fs "http://127.0.0.1:$p/health" >/dev/null || { echo "端口 $p 启动失败，见 $STATE/*.log" >&2; exit 1; }
  done
  echo "普通实例 http://127.0.0.1:$PORT  热改实例 http://127.0.0.1:$HOT_PORT"
  ;;
stop)
  if [ -f "$STATE/pids" ]; then
    while read -r pid; do kill "$pid" 2>/dev/null || true; done < "$STATE/pids"
    rm -f "$STATE/pids"
  fi
  ;;
*) echo "用法: $0 start|stop" >&2; exit 2;;
esac
