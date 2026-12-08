#!/usr/bin/env bash
# 在测试机上对一个服务实现跑一次完整评测，并采样服务进程的 RSS / CPU。
#
# 用法: run-baseline.sh <impl: python|rust> <repo: flask|cc-switch> [out_dir]
#
# 依赖（测试机 /data/oce-bench 布局）:
#   oce-py/            Python 实现（.venv 已装），同时提供 `oce bench` 评测客户端
#   bin/oce            Rust 实现（CI 产物解包）
#   bin/oce-fake-model 确定性模型服务替身
#   corpora/<repo>     钉 commit 的评测语料
#
# 每次运行使用全新数据目录，两种实现吃同一份 local profile 参数与同一个模型替身，结果可横向比较。
set -euo pipefail

IMPL=${1:?impl: python|rust}
REPO=${2:?repo: flask|cc-switch}
ROOT=/data/oce-bench
OUT=${3:-$ROOT/results/$(date +%Y%m%d-%H%M%S)-$IMPL-$REPO}
PORT=8987
FAKE_PORT=8994
DATA=$(mktemp -d /tmp/oce-baseline-XXXXXX)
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
    local url=$1
    for _ in $(seq 1 120); do
        curl -fs -o /dev/null "$url" 2>/dev/null && return 0
        sleep 0.5
    done
    echo "timeout waiting for $url" >&2
    return 1
}

"$ROOT/bin/oce-fake-model" --listen "127.0.0.1:$FAKE_PORT" > "$OUT/fake-model.log" 2>&1 &
FAKE_PID=$!
wait_http "http://127.0.0.1:$FAKE_PORT/health"

# 服务端与评测客户端共用同一把数据面 key（local profile 不设 key，服务按 API_KEY 默认值校验）。
export API_KEY=sk-oce-baseline OCE_BENCH_API_KEY=sk-oce-baseline
export EMBED_API_KEY=sk-fake RERANK_API_KEY=sk-fake LLM_API_KEY=sk-fake
export LLM_BASE_URL="http://127.0.0.1:$FAKE_PORT/v1"
# 两种实现都关闭意图外呼：TypeSafe 是外部商业服务，基线只比较本地链路。
# 脚本路径取绝对路径：下面会 cd 到 Python 仓库。
cd "$(dirname "$0")" && SCRIPT_DIR=$(pwd) && cd - > /dev/null
export RETRIEVAL_INTENT_PROVIDER_ENABLED=false
cd "$ROOT/oce-py"
case $IMPL in
    python)
        .venv/bin/oce bench serve --profile local --tag baseline --port "$PORT" --data-dir "$DATA" \
            > "$OUT/server.log" 2>&1 &
        ;;
    rust)
        # 与 `oce bench serve --profile local` 注入同一组环境变量，再直接拉起 Rust 二进制。
        mapfile -t BENCH_ENV < <(.venv/bin/python "$SCRIPT_DIR/bench-env.py" \
            bench/profiles/local.toml baseline "$DATA")
        env "${BENCH_ENV[@]}" "$ROOT/bin/oce" serve --data-dir "$DATA" --host 127.0.0.1 \
            --port "$PORT" > "$OUT/server.log" 2>&1 &
        ;;
    *) echo "unknown impl: $IMPL" >&2; exit 2 ;;
esac
SERVER_PID=$!
wait_http "http://127.0.0.1:$PORT/health"

# 两种实现都是单进程：Python 的 bench serve 在进程内跑 uvicorn，Rust 由 env exec 成 oce 本身。
TARGET_PID=$SERVER_PID

# 每 0.5 秒记录: 时间戳 RSS(KB) 累计 CPU 时钟滴答(utime+stime)
(
    while kill -0 "$TARGET_PID" 2>/dev/null; do
        rss=$(awk '/^VmRSS:/ {print $2}' "/proc/$TARGET_PID/status" 2>/dev/null || echo 0)
        ticks=$(awk '{print $14 + $15}' "/proc/$TARGET_PID/stat" 2>/dev/null || echo 0)
        echo "$(date +%s.%N) $rss $ticks"
        sleep 0.5
    done
) > "$OUT/samples.txt" &
SAMPLER_PID=$!

sleep 3
IDLE_RSS=$(awk '/^VmRSS:/ {print $2}' "/proc/$TARGET_PID/status")

START=$(date +%s.%N)
.venv/bin/oce bench run --base-url "http://127.0.0.1:$PORT" --repo "$REPO" \
    --repo-root "$ROOT/corpora/$REPO" --tag "baseline-$IMPL" --runs-dir "$OUT/runs" \
    > "$OUT/bench.log" 2>&1
END=$(date +%s.%N)

kill "$SAMPLER_PID" 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true
SAMPLER_PID=

python3 - "$OUT" "$IDLE_RSS" "$START" "$END" "$(getconf CLK_TCK)" <<'PY'
import json, pathlib, sys
out, idle_kb, start, end, clk = pathlib.Path(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4]), int(sys.argv[5])
samples = [tuple(map(float, l.split())) for l in (out / "samples.txt").read_text().splitlines() if l.strip()]
window = [s for s in samples if start <= s[0] <= end] or samples
record = json.loads(next((out / "runs").rglob("*.json")).read_text())

def pct(values, q):
    values = sorted(values)
    return values[min(len(values) - 1, int(round(q * (len(values) - 1))))] if values else None

server_ms = [row["server_elapsed_ms"] for row in record["per_query"] if not row.get("error")]
summary = {
    "idle_rss_mb": round(idle_kb / 1024, 1),
    "peak_rss_mb": round(max(s[1] for s in window) / 1024, 1),
    "server_cpu_seconds": round((window[-1][2] - window[0][2]) / clk, 1),
    "wall_seconds": round(end - start, 1),
    "uploaded": record["uploaded"],
    "skipped": record["skipped"],
    "score_pct": record["score_pct"],
    "top1_total": record["top1_total"],
    "ndcg_total": round(record["ndcg_total"], 2),
    "errors": sum(1 for row in record["per_query"] if row.get("error")),
    "retrieval_p50_ms": pct(server_ms, 0.5),
    "retrieval_p95_ms": pct(server_ms, 0.95),
}
(out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2))
print(json.dumps(summary, ensure_ascii=False, indent=2))
PY
