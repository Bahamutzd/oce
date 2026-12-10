#!/usr/bin/env bash
# 真实模型评测：对一个服务实现跑一次完整评测，并采样服务进程的 RSS / CPU。
# 模型服务为硅基流动在线 API，凭据见 /data/oce-bench/oce-secrets/siliconflow.env。
#
# 用法: run-realmodel.sh <impl: python|rust> <repo> <mode> [out_dir]
#   mode：取同目录 profile-<mode>.toml；以 embed 结尾时清空数据目录全新建索引，以 rerank 结尾时复用同前缀
#   embed 模式建好的索引（例：embed / rerank 为硅基流动，moark-embed / moark-rerank 为 moark）。
#   mode 可带「@变体」后缀（例 moark25-rerank@top25）：取 profile-moark25-rerank@top25.toml，索引仍按 @ 前的部分复用。
#   repo：corpora/<repo> 下的语料，且 oce-py/bench/datasets 下有同名数据集（flask、cc-switch、openidea…）。
#   环境变量 OCE_BIN 可指定 Rust 二进制（默认 bin/oce），OCE_PORT 可指定端口（默认 19087，两组并行时错开）。
# profile 取同目录 profile-<mode>.toml（需已同步到测试机 $ROOT/realmodel/）；若同目录还有 profile-<mode>.env，
# 启动服务前会载入它，补充 profile 表达不了的环境变量（例如 EMBED_QUERY_INSTRUCTION）。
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
REPO=${2:?repo}
ROOT=/data/oce-bench
MODE=${3:?mode: <前缀>embed|<前缀>rerank}
OUT=${4:-$ROOT/results/real-$IMPL-$REPO-$MODE}
PROFILE=$ROOT/realmodel/profile-$MODE.toml
PORT=${OCE_PORT:-19087}
PROFILE_ENV=$ROOT/realmodel/profile-$MODE.env
BIN=${OCE_BIN:-$ROOT/bin/oce}
# 数据目录持久化：embed 模式建索引，rerank 模式用 --reuse-index 复用同一份索引（省掉重复嵌入）。
BASE_MODE=${MODE%%@*}
PREFIX=${BASE_MODE%embed}; PREFIX=${PREFIX%rerank}; PREFIX=${PREFIX%-}
DATA=$ROOT/work/real-$IMPL-$REPO${PREFIX:+-$PREFIX}
REUSE=()
if [[ $BASE_MODE == *embed ]]; then rm -rf "$DATA"; else REUSE=(--reuse-index); [[ -d $DATA ]] || { echo "缺少 embed 模式索引 $DATA" >&2; exit 3; }; fi
mkdir -p "$DATA"
mkdir -p "$OUT"

cleanup() {
    [[ -n ${SAMPLER_PID:-} ]] && kill "$SAMPLER_PID" 2>/dev/null || true
    [[ -n ${SERVER_PID:-} ]] && kill "$SERVER_PID" 2>/dev/null || true
    wait 2>/dev/null || true
}
trap cleanup EXIT

wait_http() {
    local url=$1
    # 大库启动时要先把向量载入内存，最多等 5 分钟。
    for _ in $(seq 1 600); do
        curl -fs -o /dev/null "$url" 2>/dev/null && return 0
        sleep 0.5
    done
    echo "timeout waiting for $url" >&2
    return 1
}


# 服务端与评测客户端共用同一把数据面 key（local profile 不设 key，服务按 API_KEY 默认值校验）。
export API_KEY=sk-oce-baseline OCE_BENCH_API_KEY=sk-oce-baseline
# 模型服务凭据（硅基流动、moark…）：只从文件加载进环境，脚本不回显（切勿开 set -x）。
# profile 的 api_key_env 决定实际用哪把 key。
for secrets in "$ROOT"/oce-secrets/*.env; do set -a; . "$secrets"; set +a; done
if [[ -f $PROFILE_ENV ]]; then set -a; . "$PROFILE_ENV"; set +a; fi
export LLM_API_KEY=sk-unused
# 两种实现都关闭意图外呼：TypeSafe 是外部商业服务，基线只比较本地链路。
# 脚本路径取绝对路径：下面会 cd 到 Python 仓库。
export RETRIEVAL_INTENT_PROVIDER_ENABLED=false
cd "$ROOT/oce-py"
case $IMPL in
    python)
        .venv/bin/oce bench serve --profile "$PROFILE" --tag real --port "$PORT" --data-dir "$DATA" \
            > "$OUT/server.log" 2>&1 &
        ;;
    rust)
        # 与 `oce bench serve --profile local` 注入同一组环境变量，再直接拉起 Rust 二进制。
        mapfile -t BENCH_ENV < <(.venv/bin/python "$ROOT/realmodel/bench-env.py" \
            "$PROFILE" real "$DATA")
        env "${BENCH_ENV[@]}" "$BIN" serve --data-dir "$DATA" --host 127.0.0.1 \
            --port "$PORT" > "$OUT/server.log" 2>&1 &
        ;;
    *) echo "unknown impl: $IMPL" >&2; exit 2 ;;
esac
SERVER_PID=$!
LAUNCH=$(date +%s.%N)
wait_http "http://127.0.0.1:$PORT/health"
READY=$(date +%s.%N)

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
    --repo-root "$ROOT/corpora/$REPO" --tag "real-$IMPL-$MODE" --timeout 3600 "${REUSE[@]}" --runs-dir "$OUT/runs" \
    2>&1 | while IFS= read -r line; do printf '%s %s\n' "$(date +%s.%N)" "$line"; done > "$OUT/bench.log"
END=$(date +%s.%N)

kill "$SAMPLER_PID" 2>/dev/null || true
wait "$SAMPLER_PID" 2>/dev/null || true
SAMPLER_PID=

DATA_MB=$(du -sm "$DATA" | awk '{print $1}')
python3 - "$OUT" "$IDLE_RSS" "$START" "$END" "$(getconf CLK_TCK)" "$LAUNCH" "$READY" "$DATA_MB" <<'PY'
import json, pathlib, sys
out, idle_kb, start, end, clk = pathlib.Path(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4]), int(sys.argv[5])
launch, ready, data_mb = float(sys.argv[6]), float(sys.argv[7]), int(sys.argv[8])
samples = [tuple(map(float, l.split())) for l in (out / "samples.txt").read_text().splitlines() if l.strip()]
window = [s for s in samples if start <= s[0] <= end] or samples
# bench.log 每行带时间戳：「all blobs indexed」之前是上传+索引，之后是检索。
indexed_at = next((float(l.split(" ", 1)[0]) for l in (out / "bench.log").read_text().splitlines()
                   if l.split(" ", 1)[-1].startswith("all blobs indexed")), None)
def peak(lo, hi):
    vals = [s[1] for s in samples if lo <= s[0] <= hi]
    return round(max(vals) / 1024, 1) if vals else None
def cpu(lo, hi):
    w = [s for s in samples if lo <= s[0] <= hi]
    return round((w[-1][2] - w[0][2]) / clk, 1) if len(w) > 1 else None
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
    "final_rss_mb": round(window[-1][1] / 1024, 1),
    "startup_seconds": round(ready - launch, 1),
    "data_dir_mb": data_mb,
}
if indexed_at is not None:
    summary.update({
        "index_seconds": round(indexed_at - start, 1),
        "index_peak_rss_mb": peak(start, indexed_at),
        "index_cpu_seconds": cpu(start, indexed_at),
        "query_peak_rss_mb": peak(indexed_at, end),
    })
(out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2))
print(json.dumps(summary, ensure_ascii=False, indent=2))
PY
