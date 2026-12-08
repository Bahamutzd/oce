#!/bin/bash
# 本地假模型（无网络、无限流）：测纯 Rust 建索引速度与内存；建完后用 gdb 调 malloc_trim(0)
# 看分配器留存了多少可回收内存；再重启复用索引测冷启动与检索。
# 用法: fake-index-memory.sh <语料> <标签> [额外环境变量...]（语料需在 corpora/ 下且有同名 bench 数据集）
# 例: fake-index-memory.sh openidea base；fake-index-memory.sh openidea arena2 MALLOC_ARENA_MAX=2
# OCE_BIN 指定 oce 二进制，OCE_FAKE_BIN 指定 oce-fake-model。
set -u
REPO=$1; TAG=$2; shift 2
ROOT=/data/oce-bench; PORT=19387; FAKE=8994
BIN=${OCE_BIN:-$ROOT/bin/oce}
OUT=$ROOT/results/$REPO-fake-$TAG; DATA=$ROOT/work/fake-$REPO-$TAG
rm -rf "$OUT" "$DATA"; mkdir -p "$OUT" "$DATA"
rss() { awk '/^VmRSS:/ {print int($2/1024)}' /proc/$1/status; }
wait_http() { for _ in $(seq 1 600); do curl -fs -o /dev/null "$1" && return 0; sleep 0.5; done; return 1; }
${OCE_FAKE_BIN:-$ROOT/bin/oce-fake-model} --listen 127.0.0.1:$FAKE > $OUT/fake.log 2>&1 & FPID=$!
wait_http http://127.0.0.1:$FAKE/health
export API_KEY=sk-oce-baseline OCE_BENCH_API_KEY=sk-oce-baseline EMBED_API_KEY=sk-fake RERANK_API_KEY=sk-fake LLM_API_KEY=sk-fake
export LLM_BASE_URL=http://127.0.0.1:$FAKE/v1 RETRIEVAL_INTENT_PROVIDER_ENABLED=false
cd $ROOT/oce-py
mapfile -t E < <(.venv/bin/python $ROOT/realmodel/bench-env.py bench/profiles/local.toml baseline $DATA)
start_server() {
  env "$@" "${E[@]}" $BIN serve --data-dir $DATA --host 127.0.0.1 --port $PORT >> $OUT/server.log 2>&1 &
  SPID=$!; local t0=$(date +%s.%N); wait_http http://127.0.0.1:$PORT/health
  STARTUP=$(python3 -c "print(round($(date +%s.%N)-$t0,1))")
  ( while kill -0 $SPID 2>/dev/null; do echo "$(date +%s.%N) $(awk '/^VmRSS:/ {print $2}' /proc/$SPID/status) $(awk '{print $14+$15}' /proc/$SPID/stat)"; sleep 0.5; done ) >> $OUT/samples.txt 2>/dev/null &
}
bench() { .venv/bin/oce bench run --base-url http://127.0.0.1:$PORT --repo $REPO --repo-root $ROOT/corpora/$REPO --tag fake-$TAG --timeout 3600 "$@" --runs-dir $OUT/runs 2>&1 | while IFS= read -r l; do echo "$(date +%s.%N) $l"; done >> $OUT/bench.log; }
start_server "$@"
T0=$(date +%s.%N); C0=$(awk '{print $14+$15}' /proc/$SPID/stat)
bench
T1=$(date +%s.%N); C1=$(awk '{print $14+$15}' /proc/$SPID/stat)
IDX=$(grep "all blobs indexed" $OUT/bench.log | head -1 | cut -d" " -f1)
sleep ${SETTLE_SECS:-15}; AFTER=$(rss $SPID)  # 等过后台 malloc_trim 的一个检查周期（默认 10 秒）
gdb -p $SPID -batch -ex "call (int) malloc_trim(0)" > $OUT/gdb.log 2>&1; sleep 1; TRIM=$(rss $SPID)
kill $SPID; wait $SPID 2>/dev/null
start_server "$@"; STARTUP2=$STARTUP; sleep 3; IDLE2=$(rss $SPID)
Q0=$(date +%s.%N); bench --reuse-index; Q1=$(date +%s.%N); QRSS=$(rss $SPID)
kill $SPID $FPID; wait 2>/dev/null
python3 - "$OUT" <<PY
import json, glob, sys
out = sys.argv[1]
s = [tuple(map(float, l.split())) for l in open(out + "/samples.txt") if len(l.split()) == 3]
peak = lambda lo, hi: round(max([x[1] for x in s if lo <= x[0] <= hi] or [0]) / 1024)
runs = sorted(glob.glob(out + "/runs/*.json"))
lat = lambda f: sorted(r["server_elapsed_ms"] for r in json.load(open(f))["per_query"])
l2 = lat(runs[-1])
print(json.dumps({
  "tag": "$TAG", "env": "$*",
  "index_seconds": round($IDX - $T0, 1), "index_cpu_seconds": round(($C1 - $C0) / 100, 1),
  "index_peak_rss_mb": peak($T0, $IDX), "rss_after_index_mb": $AFTER, "rss_after_malloc_trim_mb": $TRIM,
  "restart_seconds": $STARTUP2, "rss_after_restart_mb": $IDLE2, "query_peak_rss_mb": peak($Q0, $Q1), "rss_after_queries_mb": $QRSS,
  "query_p50_ms": l2[len(l2)//2], "query_p95_ms": l2[int(len(l2)*0.95)],
  "data_dir_mb": int(__import__("subprocess").check_output(["du", "-sm", "$DATA"]).split()[0]),
}, ensure_ascii=False), file=open(out + "/summary.json", "w"))
print(open(out + "/summary.json").read())
PY
rm -rf "$DATA"
