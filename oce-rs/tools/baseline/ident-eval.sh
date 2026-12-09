#!/bin/bash
# 标识符出现位置通道 / RERANK_MIN_KEEP 的 A/B：假模型（无网络、确定性）+ 同一份索引，换二进制/环境变量只比较检索结果。
#
# 用法:
#   ident-eval.sh index <语料> <OCE_BIN>                 用 OCE_BIN 建好索引并保存（只建一次）
#   ident-eval.sh query <语料> <标签> <OCE_BIN> [VAR=值…]  复制索引目录，启动服务，跑评测题，结果在 results/ident-<语料>-<标签>/runs
# 对比两次结果的 per_query[].top_paths 用 ident-compare.py。
set -u
MODE=$1; REPO=$2
ROOT=/data/oce-bench; PORT=${OCE_EVAL_PORT:-19611}; FAKE=${OCE_EVAL_FAKE_PORT:-8611}
IDX=$ROOT/work/ident-$REPO-index
rss() { awk '/^VmRSS:/ {print int($2/1024)}' /proc/$1/status; }
wait_http() { for _ in $(seq 1 1200); do curl -fs -o /dev/null "$1" && return 0; sleep 0.5; done; return 1; }

start_all() {  # $1=data dir $2=bin $3=out dir, 其余=额外环境变量
  local DATA=$1 BIN=$2 OUT=$3; shift 3
  mkdir -p "$OUT"
  ${OCE_FAKE_BIN:-$ROOT/ident/oce-fake-model} --listen 127.0.0.1:$FAKE > "$OUT/fake.log" 2>&1 & FPID=$!
  wait_http http://127.0.0.1:$FAKE/health
  export API_KEY=sk-oce-baseline OCE_BENCH_API_KEY=sk-oce-baseline EMBED_API_KEY=sk-fake RERANK_API_KEY=sk-fake LLM_API_KEY=sk-fake
  export LLM_BASE_URL=http://127.0.0.1:$FAKE/v1 RETRIEVAL_INTENT_PROVIDER_ENABLED=false
  ( cd $ROOT/oce-py && .venv/bin/python $ROOT/realmodel/bench-env.py bench/profiles/local.toml baseline "$DATA" ) > "$OUT/env.txt"
  mapfile -t E < "$OUT/env.txt"
  # bench 配置里的嵌入/重排端口是固定的 8994，这里改到本脚本的假模型端口。
  E=("${E[@]//8994/$FAKE}")
  local t0=$(date +%s.%N)
  env "$@" "${E[@]}" $BIN serve --data-dir "$DATA" --host 127.0.0.1 --port $PORT >> "$OUT/server.log" 2>&1 &
  SPID=$!
  wait_http http://127.0.0.1:$PORT/health
  STARTUP=$(python3 -c "print(round($(date +%s.%N)-$t0,2))")
}

bench() {  # $1=tag $2=out, 其余=额外参数
  local TAG=$1 OUT=$2; shift 2
  ( cd $ROOT/oce-py && .venv/bin/oce bench run --base-url http://127.0.0.1:$PORT --repo $REPO \
      --repo-root $ROOT/corpora/$REPO --tag $TAG --timeout 3600 "$@" --runs-dir $OUT/runs ) >> "$OUT/bench.log" 2>&1
}

case $MODE in
probe)
  # ident-eval.sh probe <语料> <标签> <OCE_BIN> <问句文件> [VAR=值…]：不跑评测题，只用自定义问句测服务端耗时与 RSS。
  TAG=$3; BIN=$4; QFILE=$5; shift 5
  OUT=$ROOT/results/ident-$REPO-$TAG; DATA=$ROOT/work/ident-$REPO-$TAG
  rm -rf "$OUT" "$DATA"; cp -a "$IDX" "$DATA"
  start_all "$DATA" "$BIN" "$OUT" "$@"
  echo "startup_seconds=$STARTUP rss_after_start_mb=$(rss $SPID)"
  python3 $(dirname "$0")/ident-probe.py "$DATA/oce_bench.db" $PORT $SPID "$QFILE"
  kill $SPID $FPID; wait 2>/dev/null
  rm -rf "$DATA" ;;
index)
  BIN=$3; OUT=$ROOT/results/ident-$REPO-index; rm -rf "$OUT" "$IDX"; mkdir -p "$OUT" "$IDX"
  start_all "$IDX" "$BIN" "$OUT"
  bench index "$OUT"
  kill $SPID $FPID; wait 2>/dev/null
  du -sm "$IDX" ;;
query)
  TAG=$3; BIN=$4; shift 4
  OUT=$ROOT/results/ident-$REPO-$TAG; DATA=$ROOT/work/ident-$REPO-$TAG
  rm -rf "$OUT" "$DATA"; cp -a "$IDX" "$DATA"
  start_all "$DATA" "$BIN" "$OUT" "$@"
  echo "startup_seconds=$STARTUP rss_after_start_mb=$(rss $SPID)"
  bench "$TAG" "$OUT" --reuse-index
  echo "rss_after_queries_mb=$(rss $SPID)"
  kill $SPID $FPID; wait 2>/dev/null
  rm -rf "$DATA"
  ls "$OUT/runs"/*.json ;;
esac
