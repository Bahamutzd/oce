#!/usr/bin/env bash
# 服务模式契约测试：fake-model 替身 + Rust 服务（PG + Redis + Milvus + 后台 worker），跑 tests/contract。
# 用法: contract-svc.sh   （需 Milvus 已启动、PG 库 oce_milvus_e2e 与 Redis 可用；见 README）
set -euo pipefail
ROOT=/data/oce-bench
BIN=${OCE_BIN:-$ROOT/agents/milvus/oce-rs/target/release/oce}
FAKE=${FAKE:-$ROOT/bin/oce-fake-model}
CONTRACT=${CONTRACT_DIR:-$ROOT/agents/milvus/oce-rs/tests/contract}
STATE=/tmp/oce-contract-svc
PORT=${PORT:-19388}; FAKE_PORT=${FAKE_PORT:-19391}
PGPSQL=postgresql://oce_milvus:oce_milvus@127.0.0.1:5432
rm -rf "$STATE"; mkdir -p "$STATE/data"
psql "$PGPSQL/postgres" -qc "DROP DATABASE IF EXISTS oce_milvus_e2e WITH (FORCE)" -c "CREATE DATABASE oce_milvus_e2e OWNER oce_milvus"
redis-cli -n 9 flushdb >/dev/null
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT
"$FAKE" --listen "127.0.0.1:$FAKE_PORT" > "$STATE/fake.log" 2>&1 & PIDS+=($!)
(cd "$STATE" && exec env API_KEY=test-key OCE_DISABLE_DOTENV=1 \
  EMBED_ENDPOINT="http://127.0.0.1:$FAKE_PORT/v1/embeddings" EMBED_API_KEY=fake-embed-key \
  RERANK_ENDPOINT="http://127.0.0.1:$FAKE_PORT/v1/rerank" RERANK_API_KEY=fake-rerank-key \
  RETRIEVAL_INTENT_PROVIDER_ENABLED=false \
  DB_URL=postgresql+asyncpg://oce_milvus:oce_milvus@127.0.0.1:5432/oce_milvus_e2e \
  REDIS_URL=redis://127.0.0.1:6379/9 REDIS_QUEUE_NAME=oce:e2e_contract \
  MILVUS_ENDPOINT=http://127.0.0.1:19530 MILVUS_COLLECTION_NAME=e2e_contract_chunks \
  MILVUS_PATH_COLLECTION_NAME=e2e_contract_paths WORKER_ENABLED=true \
  taskset -c 0-3 "$BIN" -v serve --data-dir "$STATE/data" --host 127.0.0.1 --port "$PORT" > "$STATE/oce.log" 2>&1) &
PIDS+=($!)
for _ in $(seq 60); do curl -fs "http://127.0.0.1:$PORT/health" >/dev/null && break; sleep 0.5; done
export OCE_CONTRACT_RETRY_500=0 PYTHON=${PYTHON:-$ROOT/oce-py/.venv/bin/python}
bash "$CONTRACT/run-contract.sh" "http://127.0.0.1:$PORT" || echo "契约测试存在失败，见上"
for c in e2e_contract_chunks e2e_contract_paths; do
  curl -s -X POST http://127.0.0.1:19530/v2/vectordb/collections/drop -H 'Content-Type: application/json' -d "{\"collectionName\":\"$c\"}" >/dev/null
done
