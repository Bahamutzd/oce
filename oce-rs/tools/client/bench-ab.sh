#!/bin/bash
# Rust 客户端改前/改后 A/B（在测试机上运行；服务端为 Rust oce + 确定性假模型，每次首次同步都用全新服务）。
# 用法：bench-ab.sh <repo> <轮数> <名字1>=<bin目录1> <名字2>=<bin目录2> ...
#   每轮按交替顺序对每个版本测：CLI 首次 sync（并发 2）、无变化 sync、单文件增量 sync、CLI retrieve×5、
#   MCP 首次就绪与建完索引/静置 10 s/60 s/连续 20 次检索后的 RSS、RssAnon、线程数。结果追加到 results/client-ab/<repo>.jsonl。
# 环境变量：OCE_BIN、FAKE_BIN（同 e2e-compare.sh）。
set -uo pipefail
REPO=${1:?repo}; ROUNDS=${2:?rounds}; shift 2
ROOT=/data/oce-bench; HERE=$(cd "$(dirname "$0")" && pwd)
OCE_BIN=${OCE_BIN:-$ROOT/deploy-build/oce-b5ac022}; FAKE_BIN=${FAKE_BIN:-$ROOT/bin/oce-fake-model}
PORT=18980; FAKE=18984
OUT=$ROOT/results/client-ab; mkdir -p "$OUT"; TMP=$(mktemp -d /tmp/oce-client-ab.XXXX)
wait_http() { for _ in $(seq 1 600); do curl -fs -o /dev/null "$1" && return 0; sleep 0.5; done; return 1; }
$FAKE_BIN --listen 127.0.0.1:$FAKE > $TMP/fake.log 2>&1 & FPID=$!
SPID=""
cleanup() { [ -n "$SPID" ] && kill $SPID 2>/dev/null; kill $FPID 2>/dev/null; wait 2>/dev/null; rm -rf "$TMP"; }
trap cleanup EXIT
wait_http http://127.0.0.1:$FAKE/health
export API_KEY=sk-oce-ab EMBED_API_KEY=sk-fake RERANK_API_KEY=sk-fake LLM_API_KEY=sk-fake
export LLM_BASE_URL=http://127.0.0.1:$FAKE/v1 RETRIEVAL_INTENT_PROVIDER_ENABLED=false
mapfile -t E < <(cd $ROOT/oce-py && .venv/bin/python $ROOT/realmodel/bench-env.py bench/profiles/local.toml ab $TMP/data)
E=("${E[@]//127.0.0.1:8994/127.0.0.1:$FAKE}")
fresh_server() {
  [ -n "$SPID" ] && { kill $SPID; wait $SPID 2>/dev/null; }
  rm -rf $TMP/data; mkdir -p $TMP/data
  env "${E[@]}" $OCE_BIN serve --data-dir $TMP/data --host 127.0.0.1 --port $PORT > $TMP/server.log 2>&1 & SPID=$!
  wait_http http://127.0.0.1:$PORT/health
}
export OCE_API_URL=http://127.0.0.1:$PORT OCE_API_KEY=sk-oce-ab
# 工作区副本：增量用例会改文件，不能动语料目录。
W=$TMP/ws; cp -a $ROOT/corpora/$REPO $W
EDIT=$(cd $W && find . -type f \( -name '*.py' -o -name '*.ts' -o -name '*.java' -o -name '*.go' -o -name '*.rs' -o -name '*.js' \) | sort | head -1)
timed() { # timed <名字> <命令...>：输出 "wall rss_mb user sys"
  shift
  /usr/bin/time -f "%e %M %U %S" -o $TMP/t "$@" > $TMP/out.json 2> $TMP/err || { echo "FAIL"; tail -1 $TMP/err >&2; return 1; }
  awk '{printf "%.2f %d %.2f %.2f", $1, $2/1024, $3, $4}' $TMP/t
}
VARIANTS=("$@")
for r in $(seq 1 $ROUNDS); do
  if (( r % 2 == 0 )); then ORDER=(); for ((i=${#VARIANTS[@]}-1; i>=0; i--)); do ORDER+=("${VARIANTS[$i]}"); done; else ORDER=("${VARIANTS[@]}"); fi
  for v in "${ORDER[@]}"; do
    name=${v%%=*}; bin=${v#*=}; st=$TMP/state-$name.sqlite3; rm -f $st $st-*
    fresh_server
    first=$(timed first $bin/oce-client --root $W --state-path $st --upload-concurrency 2 sync --json)
    nochange=$(timed nochange $bin/oce-client --root $W --state-path $st sync --json)
    echo "// oce-ab edit $r $name" >> $W/$EDIT
    incr=$(timed incr $bin/oce-client --root $W --state-path $st sync --json)
    rq=(); for q in 1 2 3 4 5; do rq+=("$(timed retrieve $bin/oce-client --root $W --state-path $st retrieve --json "How is configuration loaded?")"); done
    fresh_server
    python3 $HERE/mcp-drive.py --queries $HERE/queries.json --samples 10,60 --repeat 4 -- \
      $bin/oce-client-mcp --workspace $W --state-dir $TMP/mcp-$name > $TMP/mcp.json 2> $TMP/mcp.err; rm -rf $TMP/mcp-$name
    python3 - "$r" "$name" "$first" "$nochange" "$incr" "$TMP/mcp.json" "${rq[@]}" >> $OUT/$REPO.jsonl <<'PY'
import json, sys
r, name, first, nochange, incr, mcp = sys.argv[1:7]
rq = sys.argv[7:]
def parse(x):
    if x.startswith("FAIL") or not x.strip():
        return None
    w, rss, u, s = x.split()
    return {"wall": float(w), "rss_mb": int(rss), "cpu": round(float(u) + float(s), 2)}
m = json.load(open(mcp))
row = {"round": int(r), "variant": name, "first_sync": parse(first), "nochange_sync": parse(nochange), "incr_sync": parse(incr),
       "retrieve": [parse(x) for x in rq],
       "mcp": {"status": m["status"], "ready_s": m["ready_seconds"], "samples": m.get("samples"), "query_ms": m["query_ms"]}}
print(json.dumps(row, ensure_ascii=False))
PY
    tail -1 $OUT/$REPO.jsonl | python3 -c "
import json,sys; d=json.loads(sys.stdin.read()); s=d['mcp']['samples'] or {}
f=lambda k: d[k] and f\"{d[k]['wall']}s/{d[k]['rss_mb']}MB/cpu{d[k]['cpu']}\"
print(f\"第{d['round']}轮 {d['variant']:<6} 首次 {f('first_sync')}  无变化 {f('nochange_sync')}  增量 {f('incr_sync')}  \"
      f\"检索 {[x and x['wall'] for x in d['retrieve']]}  MCP 就绪 {d['mcp']['ready_s']}s \"
      + ' '.join(f\"{k}={v['rss_mb']}MB/anon{v['anon_mb']}/thr{v['threads']}\" for k,v in s.items()))"
  done
done
