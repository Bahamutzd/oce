#!/usr/bin/env bash
# 索引进行中的检索尾延迟压测：同配置分别启动 Python / Rust 服务，运行 concurrency.py，并采样服务进程峰值 RSS。
#
# 用法: run-concurrency.sh <impl: python|rust> [out_dir] [concurrency.py 额外参数...]
set -euo pipefail

IMPL=${1:?impl: python|rust}
ROOT=/data/oce-bench
OUT=${2:-$ROOT/results/conc-$IMPL}
shift 2 || shift $#
PORT=8987
FAKE_PORT=8994
DATA=$(mktemp -d /tmp/oce-conc-XXXXXX)
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$OUT"

cleanup() {
    [[ -n ${SAMPLER_PID:-} ]] && kill "$SAMPLER_PID" 2>/dev/null || true
    [[ -n ${SERVER_PID:-} ]] && kill "$SERVER_PID" 2>/dev/null || true
    [[ -n ${FAKE_PID:-} ]] && kill "$FAKE_PID" 2>/dev/null || true
    wait 2>/dev/null || true
    rm -rf "$DATA"
}
trap cleanup EXIT

wait_http() {
    for _ in $(seq 1 240); do
        curl -fs -o /dev/null "$1" 2>/dev/null && return 0
        sleep 0.5
    done
    echo "timeout waiting for $1" >&2
    return 1
}

"$ROOT/bin/oce-fake-model" --listen "127.0.0.1:$FAKE_PORT" > "$OUT/fake-model.log" 2>&1 &
FAKE_PID=$!
wait_http "http://127.0.0.1:$FAKE_PORT/health"

export API_KEY=sk-oce-conc OCE_BENCH_API_KEY=sk-oce-conc
export EMBED_API_KEY=sk-fake RERANK_API_KEY=sk-fake LLM_API_KEY=sk-fake
export RETRIEVAL_INTENT_PROVIDER_ENABLED=false
cd "$ROOT/oce-py"
case $IMPL in
    python)
        .venv/bin/oce bench serve --profile local --tag conc --port "$PORT" --data-dir "$DATA" \
            > "$OUT/server.log" 2>&1 &
        ;;
    rust)
        mapfile -t BENCH_ENV < <(.venv/bin/python "$SCRIPT_DIR/bench-env.py" \
            bench/profiles/local.toml conc "$DATA")
        env "${BENCH_ENV[@]}" "$ROOT/bin/oce" serve --data-dir "$DATA" --host 127.0.0.1 \
            --port "$PORT" > "$OUT/server.log" 2>&1 &
        ;;
    *) echo "unknown impl: $IMPL" >&2; exit 2 ;;
esac
SERVER_PID=$!
wait_http "http://127.0.0.1:$PORT/health"

(
    while kill -0 "$SERVER_PID" 2>/dev/null; do
        awk '/^VmRSS:/ {print $2}' "/proc/$SERVER_PID/status" 2>/dev/null || true
        sleep 0.5
    done
) > "$OUT/rss.txt" &
SAMPLER_PID=$!

.venv/bin/python "$SCRIPT_DIR/concurrency.py" --base-url "http://127.0.0.1:$PORT" \
    --api-key "$API_KEY" --out "$OUT/result.json" "$@" > "$OUT/concurrency.log" 2>&1 || {
    echo "concurrency.py 失败，见 $OUT/concurrency.log" >&2
    tail -20 "$OUT/concurrency.log" >&2
    exit 1
}

kill "$SAMPLER_PID" 2>/dev/null || true
SAMPLER_PID=
peak=$(sort -n "$OUT/rss.txt" | tail -1)
python3 - "$OUT/result.json" "$peak" <<'PY'
import json, sys
path, peak_kb = sys.argv[1], int(sys.argv[2] or 0)
data = json.load(open(path))
data["server_peak_rss_mb"] = round(peak_kb / 1024, 1)
json.dump(data, open(path, "w"), ensure_ascii=False, indent=2)
print(json.dumps(data, ensure_ascii=False, indent=2))
PY
