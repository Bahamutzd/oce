#!/usr/bin/env bash
# 服务模式端到端评测：PostgreSQL + Redis + Milvus + 后台 worker，真实模型（硅基流动）。
# 用法: run-e2e.sh <tag> <flask|cc-switch> <embed|norerank|rerank> [oce 二进制]
#   embed    清空 PG 库 / Milvus 集合 / Redis 队列后全量上传建索引（等后台 worker 写完向量），不开 rerank
#   norerank 复用已建索引，不开 rerank；  rerank  复用已建索引，开 rerank
# 前置：Milvus 已由 start-milvus.sh 启动；PG 库 oce_milvus_e2e（角色 oce_milvus，见 README）；Redis 7。
# 进程限制在 0-3 号核，避免干扰测试机上的其它性能测量。凭据只从 siliconflow.env 读入环境，不回显。
set -euo pipefail
TAG=${1:?tag}; REPO=${2:?repo}; MODE=${3:?mode}
BIN=${4:-/data/oce-bench/agents/milvus/oce-rs/target/release/oce}
ROOT=/data/oce-bench
PORT=${E2E_PORT:-19387}
MILVUS=${MILVUS_URL:-http://127.0.0.1:19530}
PGURL=${E2E_PG_URL:-postgresql+asyncpg://oce_milvus:oce_milvus@127.0.0.1:5432/oce_milvus_e2e}
PGPSQL=${E2E_PG_PSQL:-postgresql://oce_milvus:oce_milvus@127.0.0.1:5432}
REDIS=${E2E_REDIS_URL:-redis://127.0.0.1:6379/9}
PREFIX=e2e_${TAG//[^a-zA-Z0-9]/_}_${REPO//[^a-zA-Z0-9]/_}
DATA=$ROOT/work/e2e-$TAG-$REPO
OUT=$ROOT/results/e2e-$TAG-$REPO-$MODE
profile=$MODE; [[ $MODE == norerank ]] && profile=embed
reuse=()

if [[ $MODE == embed ]]; then
    # 全新环境：PG 库重建、Redis 库清空、Milvus 里本 tag 的集合删除。
    psql "$PGPSQL/postgres" -qc "DROP DATABASE IF EXISTS oce_milvus_e2e WITH (FORCE)" -c "CREATE DATABASE oce_milvus_e2e OWNER oce_milvus"
    redis-cli -n 9 flushdb >/dev/null
    for c in ${PREFIX}_chunks ${PREFIX}_paths; do
        curl -s -X POST "$MILVUS/v2/vectordb/collections/drop" -H 'Content-Type: application/json' -d "{\"collectionName\":\"$c\"}" >/dev/null || true
    done
    rm -rf "$DATA"
else
    reuse=(--reuse-index)
fi
mkdir -p "$DATA" "$OUT"; rm -rf "$OUT/runs"

(
    export API_KEY=sk-oce-baseline OCE_BENCH_API_KEY=sk-oce-baseline
    set -a; . "$ROOT/oce-secrets/siliconflow.env"; set +a
    export LLM_API_KEY=sk-unused RETRIEVAL_INTENT_PROVIDER_ENABLED=false
    cd "$ROOT/oce-py"
    mapfile -t BENCH_ENV < <(.venv/bin/python "$ROOT/realmodel/bench-env.py" "$ROOT/realmodel/profile-$profile.toml" "e2e$TAG" "$DATA")
    # 服务模式覆盖：PG + Redis + Milvus REST + 后台 worker；集合名按 tag/仓库隔离。
    SVC=(DB_URL="$PGURL" REDIS_URL="$REDIS" MILVUS_ENDPOINT="$MILVUS" WORKER_ENABLED=true
         MILVUS_COLLECTION_NAME="${PREFIX}_chunks" MILVUS_PATH_COLLECTION_NAME="${PREFIX}_paths"
         REDIS_QUEUE_NAME="oce:e2e_$TAG")
    START=$(date +%s.%N)
    env "${BENCH_ENV[@]}" "${SVC[@]}" ${E2E_EXTRA_ENV:-} taskset -c 0-3 "$BIN" serve --data-dir "$DATA" --host 127.0.0.1 --port "$PORT" > "$OUT/server.log" 2>&1 &
    SPID=$!
    trap 'kill $SPID 2>/dev/null || true' EXIT
    for _ in $(seq 1 120); do curl -fs -o /dev/null "http://127.0.0.1:$PORT/health" 2>/dev/null && break; sleep 0.5; done
    .venv/bin/oce bench run --base-url "http://127.0.0.1:$PORT" --repo "$REPO" \
        --repo-root "$ROOT/corpora/$REPO" --tag "e2e-$TAG-$MODE" --timeout 3600 "${reuse[@]}" --runs-dir "$OUT/runs" \
        2>&1 | while IFS= read -r line; do printf '%s %s\n' "$(date +%s.%N)" "$line"; done > "$OUT/bench.log"
    END=$(date +%s.%N)
    echo "$START $END" > "$OUT/wall.txt"
    kill $SPID 2>/dev/null || true; wait $SPID 2>/dev/null || true
)

python3 - "$OUT" <<'PY'
import json, pathlib, sys
out = pathlib.Path(sys.argv[1])
r = json.loads(next((out / "runs").rglob("*.json")).read_text())
ms = sorted(x["server_elapsed_ms"] for x in r["per_query"] if not x.get("error"))
p = lambda q: ms[min(len(ms) - 1, int(round(q * (len(ms) - 1))))] if ms else None
s = {"score_pct": r["score_pct"], "top1": r["top1_total"], "ndcg": round(r["ndcg_total"], 2),
     "p50": p(0.5), "p95": p(0.95), "wall_seconds": round(r["wall_seconds"], 1), "uploaded": r["uploaded"],
     "errors": sum(1 for x in r["per_query"] if x.get("error"))}
# bench.log 逐行带时间戳：从启动到「all blobs indexed」即上传 + 后台 worker 建完索引的耗时。
start = float((out / "wall.txt").read_text().split()[0])
idx = next((float(l.split(" ", 1)[0]) for l in (out / "bench.log").read_text().splitlines()
            if l.split(" ", 1)[-1].startswith("all blobs indexed")), None)
if idx is not None:
    s["index_seconds"] = round(idx - start, 1)
(out / "summary.json").write_text(json.dumps(s))
print(out.name, json.dumps(s))
PY
