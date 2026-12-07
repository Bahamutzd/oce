#!/usr/bin/env bash
# 质量实验评测：用指定二进制对一份基准跑 embed（建索引）+ rerank（复用索引）两组，输出 summary.json。
# 用法: run-quality.sh <tag> <flask|cc-switch> <embed|rerank|norerank|both|reuse> [bin]
# 额外环境变量（如 RETRIEVAL_XXX=...）原样透传给服务，用于消融开关。
# 与 run-realmodel.sh 同口径（同 profile），区别：二进制可指定、数据目录按 tag 隔离、不采样 RSS。
set -euo pipefail
TAG=${1:?tag}; REPO=${2:?repo}; MODE=${3:?mode}
BIN=${4:-/data/oce-bench/agents/quality/oce-rs/target/release/oce}
ROOT=/data/oce-bench
PORT=${QUALITY_PORT:-19187}
# INDEX_TAG 指向已建好的索引目录（只读复用）；缺省与 TAG 相同。
DATA=$ROOT/work/q-${INDEX_TAG:-$TAG}-$REPO

run_one() {
    local mode=$1
    local out=$ROOT/results/q-$TAG-$REPO-$mode
    local reuse=()
    local profile=$mode
    # norerank = 复用索引、关 rerank（profile 同 embed）；rerank = 复用索引、开 rerank。
    [[ $mode == norerank ]] && profile=embed
    if [[ $mode == embed ]]; then rm -rf "$DATA"; else reuse=(--reuse-index); [[ -d $DATA ]] || { echo "缺少索引 $DATA" >&2; return 3; }; fi
    mkdir -p "$DATA" "$out"; rm -rf "$out/runs"
    (
        export API_KEY=sk-oce-baseline OCE_BENCH_API_KEY=sk-oce-baseline
        set -a; . "$ROOT/oce-secrets/siliconflow.env"; set +a
        export LLM_API_KEY=sk-unused RETRIEVAL_INTENT_PROVIDER_ENABLED=false
        cd "$ROOT/oce-py"
        mapfile -t BENCH_ENV < <(.venv/bin/python "$ROOT/realmodel/bench-env.py" "$ROOT/realmodel/profile-$profile.toml" "q$TAG" "$DATA")
        # QENV：空格分隔的 KEY=VAL，排在 profile 环境之后，可覆盖 profile 里的同名参数。
        read -ra QE <<< "${QENV:-}"
        # 值以 @NAME 开头时展开为环境变量 NAME 的内容（用于引用密钥而不把它写进命令行/日志）。
        for i in "${!QE[@]}"; do
            if [[ ${QE[i]} == *=@* ]]; then ref=${QE[i]#*=@}; QE[i]=${QE[i]%%=@*}=${!ref}; fi
        done
        env "${BENCH_ENV[@]}" "${QE[@]}" "$BIN" serve --data-dir "$DATA" --host 127.0.0.1 --port "$PORT" > "$out/server.log" 2>&1 &
        SPID=$!
        trap 'kill $SPID 2>/dev/null || true' EXIT
        for _ in $(seq 1 120); do curl -fs -o /dev/null "http://127.0.0.1:$PORT/health" 2>/dev/null && break; sleep 0.5; done
        .venv/bin/oce bench run --base-url "http://127.0.0.1:$PORT" --repo "$REPO" \
            --repo-root "$ROOT/corpora/$REPO" --tag "q-$TAG-$mode" --timeout 3600 "${reuse[@]}" --runs-dir "$out/runs" \
            > "$out/bench.log" 2>&1
        kill $SPID 2>/dev/null || true; wait $SPID 2>/dev/null || true
    )
    python3 - "$out" <<'PY'
import json, pathlib, sys
out = pathlib.Path(sys.argv[1])
r = json.loads(next((out / "runs").rglob("*.json")).read_text())
ms = sorted(x["server_elapsed_ms"] for x in r["per_query"] if not x.get("error"))
p = lambda q: ms[min(len(ms) - 1, int(round(q * (len(ms) - 1))))] if ms else None
s = {"score_pct": r["score_pct"], "top1": r["top1_total"], "ndcg": round(r["ndcg_total"], 2),
     "p50": p(0.5), "p95": p(0.95), "errors": sum(1 for x in r["per_query"] if x.get("error"))}
(out / "summary.json").write_text(json.dumps(s))
print(out.name, json.dumps(s))
PY
}
case $MODE in
    both) run_one embed; run_one rerank ;;
    reuse) run_one norerank; run_one rerank ;;
    *) run_one "$MODE" ;;
esac
