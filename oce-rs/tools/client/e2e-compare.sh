#!/bin/bash
# Python 版与 Rust 版客户端的端到端对照（在测试机上运行；服务端为 Rust oce + oce-fake-model，确定性结果）。
#   mcp <repo>        两版 oce-client-mcp 各在全新服务上索引 <repo>，比较首次就绪耗时、常驻内存与检索结果
#   sync <repo> <c..> Rust 版 oce-client sync 在全新服务上按不同上传并发各跑一次（耗时、峰值内存）
# 环境变量：OCE_BIN、FAKE_BIN、RUST_BIN_DIR（含 oce-client / oce-client-mcp）、PY（带 mcp 的 python）、PY_SRC（Python 客户端 src）
set -uo pipefail
MODE=${1:?mode}; REPO=${2:?repo}; shift 2
ROOT=/data/oce-bench; HERE=$(cd "$(dirname "$0")" && pwd)
OCE_BIN=${OCE_BIN:-$ROOT/deploy-build/oce-b5ac022}; FAKE_BIN=${FAKE_BIN:-$ROOT/bin/oce-fake-model}
RUST_BIN_DIR=${RUST_BIN_DIR:?RUST_BIN_DIR}; PY=${PY:-/tmp/oce-client-test/venv/bin/python}; PY_SRC=${PY_SRC:?PY_SRC}
PORT=18990; FAKE=18994; W=$ROOT/corpora/$REPO
OUT=$ROOT/results/client-e2e/$MODE-$REPO; mkdir -p "$OUT"; TMP=$(mktemp -d /tmp/oce-client-e2e.XXXX)
wait_http() { for _ in $(seq 1 600); do curl -fs -o /dev/null "$1" && return 0; sleep 0.5; done; return 1; }
$FAKE_BIN --listen 127.0.0.1:$FAKE > $TMP/fake.log 2>&1 & FPID=$!
SPID=""
cleanup() { [ -n "$SPID" ] && kill $SPID 2>/dev/null; kill $FPID 2>/dev/null; wait 2>/dev/null; rm -rf "$TMP"; }
trap cleanup EXIT
wait_http http://127.0.0.1:$FAKE/health
export API_KEY=sk-oce-e2e EMBED_API_KEY=sk-fake RERANK_API_KEY=sk-fake LLM_API_KEY=sk-fake
export LLM_BASE_URL=http://127.0.0.1:$FAKE/v1 RETRIEVAL_INTENT_PROVIDER_ENABLED=false
mapfile -t E < <(cd $ROOT/oce-py && .venv/bin/python $ROOT/realmodel/bench-env.py bench/profiles/local.toml e2e $TMP/data)
# local profile 把嵌入/重排端点写死为 127.0.0.1:8994；改指向本脚本起的假模型端口。
E=("${E[@]//127.0.0.1:8994/127.0.0.1:$FAKE}")
fresh_server() {
  [ -n "$SPID" ] && { kill $SPID; wait $SPID 2>/dev/null; }
  rm -rf $TMP/data; mkdir -p $TMP/data
  env "${E[@]}" $OCE_BIN serve --data-dir $TMP/data --host 127.0.0.1 --port $PORT > $TMP/server.log 2>&1 & SPID=$!
  wait_http http://127.0.0.1:$PORT/health
}
export OCE_API_URL=http://127.0.0.1:$PORT OCE_API_KEY=sk-oce-e2e
case $MODE in
  mcp)
    fresh_server
    PYTHONPATH=$PY_SRC python3 $HERE/mcp-drive.py --queries $HERE/queries.json -- \
      env PYTHONPATH=$PY_SRC $PY -m oce_client.mcp_server --workspace $W --state-dir $TMP/py-state > $OUT/python.json
    fresh_server
    python3 $HERE/mcp-drive.py --queries $HERE/queries.json -- \
      $RUST_BIN_DIR/oce-client-mcp --workspace $W --state-dir $TMP/rust-state > $OUT/rust.json
    python3 - "$OUT" <<'PY'
import json, sys
out = sys.argv[1]
p, r = (json.load(open(f"{out}/{n}.json")) for n in ("python", "rust"))
same = sum(p["results"][q] == r["results"][q] for q in p["results"])
print(f"检索结果一致：{same}/{len(p['results'])}")
for n, d in (("Python", p), ("Rust", r)):
    print(f"{n:6} 就绪 {d['ready_seconds']:>6} s  启动后 {d['startup_rss_mb']:>6} MB  建完索引 {d['rss_after_index_mb']:>6} MB  "
          f"静置 {d['idle_rss_mb']:>6} MB  检索 {d['query_ms']} ms")
PY
    ;;
  sync)
    for c in "$@"; do
      fresh_server
      # 每次都用全新的状态库：同一并发数重复运行时不能复用上一轮的状态（否则几乎不上传）。
      rm -f $TMP/state-$c.sqlite3 $TMP/state-$c.sqlite3-wal $TMP/state-$c.sqlite3-shm
      /usr/bin/time -f "%e %M" -o $TMP/time $RUST_BIN_DIR/oce-client --root $W --state-path $TMP/state-$c.sqlite3 \
        --upload-concurrency $c sync --json > $TMP/sync-$c.json 2> $TMP/sync-$c.err || { echo "并发 $c 失败：$(tail -1 $TMP/sync-$c.err)"; continue; }
      read wall kb < $TMP/time
      echo "并发 $c：耗时 ${wall}s，峰值 RSS $((kb/1024)) MB，上传 $(python3 -c "import json;print(len(json.load(open('$TMP/sync-$c.json'))['uploaded_blob_names']))") 个" | tee -a $OUT/summary.txt
    done
    ;;
esac
