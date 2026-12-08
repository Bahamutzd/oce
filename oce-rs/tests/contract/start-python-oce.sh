#!/usr/bin/env bash
# 在测试机上启动 fake-model 与 Python 版 OCE（个人模式），用于生成契约基准。
# 用法：start-python-oce.sh start | stop
# 产物：$STATE/pids、普通实例 http://127.0.0.1:18986、热改实例 http://127.0.0.1:18994
set -euo pipefail
OCE_PY="${OCE_PY:-/data/oce-bench/oce-py}"
FAKE="${FAKE:-/data/oce-bench/bin/oce-fake-model}"
STATE="${STATE:-/tmp/oce-contract-state}"
FAKE_PORT="${FAKE_PORT:-18990}"
PORT="${PORT:-18986}"
HOT_PORT="${HOT_PORT:-18994}"
KEY="${OCE_CONTRACT_API_KEY:-test-key}"

case "${1:-start}" in
start)
  mkdir -p "$STATE"
  : > "$STATE/pids"
  "$FAKE" --listen "127.0.0.1:$FAKE_PORT" > "$STATE/fake.log" 2>&1 &
  echo $! >> "$STATE/pids"
  start_oce() { # <port> <data-dir> <log> [额外 env...]
    local port="$1" dir="$2" log="$3"; shift 3
    mkdir -p "$dir"
    (cd "$OCE_PY" && exec env API_KEY="$KEY" \
      EMBED_ENDPOINT="http://127.0.0.1:$FAKE_PORT/v1/embeddings" EMBED_API_KEY=fake-embed-key \
      RERANK_ENDPOINT="http://127.0.0.1:$FAKE_PORT/v1/rerank" RERANK_API_KEY=fake-rerank-key \
      RETRIEVAL_INTENT_PROVIDER_ENABLED=false "$@" \
      .venv/bin/oce serve --data-dir "$dir" --host 127.0.0.1 --port "$port" > "$log" 2>&1) &
    # 子 shell 用 exec 替换为服务进程，$! 即服务自身 PID
    echo $! >> "$STATE/pids"
  }
  start_oce "$PORT" "$STATE/data" "$STATE/oce.log"
  start_oce "$HOT_PORT" "$STATE/data-hot" "$STATE/oce-hot.log" OCE_BENCH_HOT_CONFIG=allow
  for p in "$PORT" "$HOT_PORT"; do
    for _ in $(seq 60); do curl -fs "http://127.0.0.1:$p/health" >/dev/null && break; sleep 1; done
    curl -fs "http://127.0.0.1:$p/health" >/dev/null || { echo "端口 $p 启动失败，见 $STATE/*.log" >&2; exit 1; }
  done
  echo "普通实例 http://127.0.0.1:$PORT  热改实例 http://127.0.0.1:$HOT_PORT"
  ;;
stop)
  if [ -f "$STATE/pids" ]; then
    # 按记录的 PID 精确关闭，不做宽泛 pkill
    while read -r pid; do kill "$pid" 2>/dev/null || true; done < "$STATE/pids"
    rm -f "$STATE/pids"
  fi
  ;;
*) echo "用法: $0 start|stop" >&2; exit 2;;
esac
