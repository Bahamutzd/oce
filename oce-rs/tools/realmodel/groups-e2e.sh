#!/bin/bash
# 模型分组端到端验证（测试机）：oce-fake-model + fault-proxy.py 扮演多个渠道，真实 oce 服务跑一个基准仓库。
# 用法: groups-e2e.sh [repo=flask]；OCE_BIN、OCE_FAKE_BIN 可指定二进制。
# 跑两遍：baseline（无分组，环境变量直连 fake-model）与 groups（经管理接口建分组：嵌入 3 个渠道——额度大、
# 额度小且 5% 返回 500、整体宕机；重排 2 个渠道——单次最多 25 个文档、RPM 120）。
# fake 模型确定且重排逐文档打分，两遍得分应完全一致；另统计各渠道分到的请求与状态码、管理接口的运行时统计。
set -u
REPO=${1:-flask}; ROOT=/data/oce-bench; PORT=19487; FAKE=18990
BIN=${OCE_BIN:-$ROOT/bin/oce}; FAKEBIN=${OCE_FAKE_BIN:-$ROOT/bin/oce-fake-model}
PY=$ROOT/oce-py/.venv/bin/python; PROXY=$ROOT/realmodel/fault-proxy.py
OUT=$ROOT/results/groups-e2e-$REPO; rm -rf "$OUT"; mkdir -p "$OUT"
pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null; wait 2>/dev/null; }
trap cleanup EXIT
wait_http() { for _ in $(seq 1 600); do curl -fs -o /dev/null "$1" && return 0; sleep 0.5; done; echo "timeout $1" >&2; return 1; }
"$FAKEBIN" --listen 127.0.0.1:$FAKE > "$OUT/fake.log" 2>&1 & pids+=($!)
wait_http http://127.0.0.1:$FAKE/health
proxy() { local name=$1 port=$2; shift 2; "$PY" "$PROXY" http://127.0.0.1:$FAKE "$port" "$OUT/$name.jsonl" "$@" > "$OUT/$name.log" 2>&1 & pids+=($!); }
proxy embed-a 18101 --rpm 600
proxy embed-b 18102 --rpm 200 --fail-rate 0.05
proxy embed-c 18103 --down
proxy rerank-a 18111 --max-items 25
proxy rerank-b 18112 --rpm 120
sleep 2
export API_KEY=sk-oce-e2e OCE_BENCH_API_KEY=sk-oce-e2e ADMIN_API_KEY=sk-admin-e2e EMBED_API_KEY=sk-fake RERANK_API_KEY=sk-fake LLM_API_KEY=sk-fake
export LLM_BASE_URL=http://127.0.0.1:$FAKE/v1 RETRIEVAL_INTENT_PROVIDER_ENABLED=false
api() { curl -s -X "$1" -H "Authorization: Bearer $ADMIN_API_KEY" -H "Content-Type: application/json" "http://127.0.0.1:$PORT$2" ${3:+-d "$3"}; }
id_of() { python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["id"]) if "id" in d else sys.exit("请求失败: " + json.dumps(d, ensure_ascii=False))'; }
setup_baseline() { :; }
setup_groups() {
  local ge gr
  ge=$(api POST /admin/model-groups '{"kind":"embed","name":"fake 嵌入","model":"fake-embed","dimensions":1024}' | id_of) || return 1
  gr=$(api POST /admin/model-groups '{"kind":"rerank","name":"fake 重排","model":"fake-rerank"}' | id_of) || return 1
  api POST /admin/credentials "{\"kind\":\"embed\",\"name\":\"嵌入A（额度大）\",\"api_key\":\"sk-a\",\"endpoint\":\"http://127.0.0.1:18101/v1/embeddings\",\"model\":\"fake-a\",\"group_id\":$ge,\"priority\":10,\"rate_limit\":600,\"max_concurrency\":4,\"max_batch_size\":16}" | id_of > /dev/null || return 1
  api POST /admin/credentials "{\"kind\":\"embed\",\"name\":\"嵌入B（额度小、偶发500）\",\"api_key\":\"sk-b\",\"endpoint\":\"http://127.0.0.1:18102/v1/embeddings\",\"model\":\"fake-b\",\"group_id\":$ge,\"priority\":10,\"rate_limit\":200,\"max_concurrency\":2,\"max_batch_size\":8}" | id_of > /dev/null || return 1
  api POST /admin/credentials "{\"kind\":\"embed\",\"name\":\"嵌入C（宕机）\",\"api_key\":\"sk-c\",\"endpoint\":\"http://127.0.0.1:18103/v1/embeddings\",\"model\":\"fake-c\",\"group_id\":$ge,\"priority\":10}" | id_of > /dev/null || return 1
  api POST /admin/credentials "{\"kind\":\"rerank\",\"name\":\"重排A（≤25 文档）\",\"api_key\":\"sk-ra\",\"endpoint\":\"http://127.0.0.1:18111/v1/rerank\",\"model\":\"fake-rerank-a\",\"group_id\":$gr,\"priority\":10,\"max_batch_size\":25}" | id_of > /dev/null || return 1
  api POST /admin/credentials "{\"kind\":\"rerank\",\"name\":\"重排B（RPM 120）\",\"api_key\":\"sk-rb\",\"endpoint\":\"http://127.0.0.1:18112/v1/rerank\",\"model\":\"fake-rerank-b\",\"group_id\":$gr,\"priority\":10,\"rate_limit\":120}" | id_of > /dev/null || return 1
  api POST /admin/model-groups/$ge/activate > "$OUT/activate-embed.json"
  api POST /admin/model-groups/$gr/activate > "$OUT/activate-rerank.json"
  api POST /admin/credentials/reload > "$OUT/reload.json"
  api GET /admin/model-groups > "$OUT/groups.json"
  # 分组必须真正生效，否则后面的评测会沿用单条委托、得出「两遍一致」的假阳性。
  python3 - "$OUT" <<'PY' || return 1
import json, sys
out = sys.argv[1]
for kind in ("embed", "rerank"):
    d = json.load(open(f"{out}/activate-{kind}.json"))
    if d.get("status") != "active":
        sys.exit(f"启用 {kind} 分组失败: {json.dumps(d, ensure_ascii=False)}")
r = json.load(open(f"{out}/reload.json"))
if r.get("reloaded") is not True or r.get("pool_size") != 3:
    sys.exit(f"热加载未生效或嵌入渠道数不是 3: {r}")
print("分组已启用并热加载:", r)
PY
}
cd "$ROOT/oce-py"
run() {
  local label=$1 data=$ROOT/work/groups-e2e-$1
  rm -rf "$data"; mkdir -p "$data"
  mapfile -t E < <("$PY" "$ROOT/realmodel/bench-env.py" "$ROOT/realmodel/profile-fake-groups.toml" e2e "$data")
  env "${E[@]}" "$BIN" serve --data-dir "$data" --host 127.0.0.1 --port $PORT > "$OUT/server-$label.log" 2>&1 &
  local spid=$!
  wait_http http://127.0.0.1:$PORT/health || return 1
  "setup_$label" || { echo "setup_$label 失败" >&2; kill $spid; return 1; }
  for f in "$OUT"/*.jsonl; do : > "$f"; done
  .venv/bin/oce bench run --base-url http://127.0.0.1:$PORT --repo "$REPO" --repo-root "$ROOT/corpora/$REPO" \
      --tag "e2e-$label" --timeout 3600 --runs-dir "$OUT/runs-$label" > "$OUT/bench-$label.log" 2>&1
  local bench_rc=$?
  api GET /admin/model-groups/runtime > "$OUT/runtime-$label.json"
  mkdir -p "$OUT/proxy-$label"; cp "$OUT"/*.jsonl "$OUT/proxy-$label/" 2>/dev/null
  kill $spid; wait $spid 2>/dev/null
  rm -rf "$data"
  # 函数在 `||` 条件里调用，set -e 不生效：显式传播评测的退出码。
  [ $bench_rc -eq 0 ] || { echo "评测 $label 失败（退出码 $bench_rc），见 $OUT/bench-$label.log" >&2; return 1; }
}
run baseline || exit 1
run groups || exit 1
python3 - "$OUT" <<'PY'
import collections, glob, json, os, sys
out = sys.argv[1]
problems = []
def rec(label):
    f = glob.glob(f"{out}/runs-{label}/**/*.json", recursive=True)
    return json.load(open(f[0])) if f else None
b, g = rec("baseline"), rec("groups")
for label, r in (("无分组", b), ("分组", g)):
    if r:
        errors = sum(1 for q in r['per_query'] if q.get('error'))
        print(f"{label}: score={r['score_pct']:.4f} top1={r['top1_total']} ndcg={r['ndcg_total']:.4f} errors={errors}")
        if errors:
            problems.append(f"{label} 有 {errors} 道题报错")
    else:
        print(f"{label}: 没有结果"); problems.append(f"{label} 没有结果")
if b and g:
    if len(b["per_query"]) != len(g["per_query"]):
        problems.append("两遍题数不同")
    same = all(qb["top_paths"] == qg["top_paths"] for qb, qg in zip(b["per_query"], g["per_query"]))
    print("逐题 top_paths 完全一致:", same)
    if not same:
        problems.append("逐题 top_paths 不一致")
print("各渠道收到的请求（分组那一遍）：")
for f in sorted(glob.glob(f"{out}/proxy-groups/*.jsonl")):
    rows = [json.loads(l) for l in open(f) if l.strip()]
    st = collections.Counter(r["status"] for r in rows)
    items = [r["items"] for r in rows]
    print(f"  {os.path.basename(f)[:-6]:<9} 请求 {len(rows):>5}  状态 {dict(st)}  条数 最多 {max(items) if items else 0}  合计 {sum(items)}")
# 运行时统计必须是 {"channels": [...]}：无分组那一遍为空，分组那一遍恰好是脚本建的 3 个嵌入 + 2 个重排渠道，且确有请求。
EXPECTED = {"嵌入A（额度大）", "嵌入B（额度小、偶发500）", "嵌入C（宕机）", "重排A（≤25 文档）", "重排B（RPM 120）"}
for label in ("baseline", "groups"):
    try:
        rt = json.load(open(f"{out}/runtime-{label}.json"))
        channels = rt["channels"]
        if not isinstance(channels, list):
            raise ValueError(f"channels 不是列表: {rt}")
    except Exception as e:
        print(f"{label} 运行时统计无效:", e); problems.append(f"{label} 运行时统计无效"); continue
    names = {c.get("name") for c in channels}
    if label == "baseline":
        if channels:
            problems.append(f"无分组时运行时统计应为空，实际 {sorted(names)}")
        continue
    for c in channels:
        print("  运行时:", {k: c.get(k) for k in ("name", "requests", "successes", "rate_limited", "failures", "in_flight", "cooldown_seconds", "tokens")})
    if names != EXPECTED:
        problems.append(f"运行时统计的渠道集合不符：{sorted(names)}")
    if sum(c.get("successes", 0) for c in channels) == 0:
        problems.append("运行时统计里没有任何成功请求")
if problems:
    sys.exit("端到端验证失败：" + "；".join(problems))
print("端到端验证通过")
PY
