#!/usr/bin/env bash
# 核数受限扩展性矩阵：在不同 CPU 限制（taskset 亲和性 / cgroup 配额）× 检索并发下测
# oce-perf 的索引耗时与检索 p50/p95/p99/qps。
#
# 用法:
#   run-scaling.sh [选项]
#     --bin PATH        oce-perf 二进制（默认 /data/oce-bench/bin/oce-perf）
#     --out DIR         结果目录（默认 /data/oce-bench/results/scaling-<时间戳>）
#     --limits "a b c"  CPU 限制列表，默认 "ts:4 ts:4-5 ts:4-7 cg:200"
#                         ts:<cpulist>      taskset -c <cpulist>（亲和性）
#                         cg:<百分比>[@cpulist]  systemd-run --scope -p CPUQuota=<百分比>%，
#                                              可选再叠加 taskset（例 cg:200@4-7，避免占用别人的核）
#                         none              不限制（整机）
#                       8 核整机矩阵：--limits "ts:0 ts:0-1 ts:0-3 ts:0-7 cg:200 cg:400"
#     --corpora "a b"   语料，默认 "flask cc-switch cc-switch:5"（名字[:scale]；cc-switch:20 约 20600 blob，很慢）
#     --conc "1 2 4 8"  检索并发，默认 "1 2 4 8"
#     --iterations N    每种工作集方式把全部题目重复几遍（默认 3；flask 自动 ×3）
#     --index-conc N    索引上传并发（默认 1）
#     --data-root DIR   临时数据根目录（默认 /data/oce-bench/scaling-data；每个组合用完即删）
#     --reps N          整个矩阵重复次数（默认 1；做 A/B 请交替跑 A、B 两个二进制，各 3 次取中位数）
#
# 每个（限制 × 语料）：先用 `search --search-concurrency <第一个并发>` 跑一次（含索引，记录索引耗时/files/s），
# 之后其它并发用 `--reuse-index` 复用同一数据目录（启动时需重新加载向量库，不计入检索延迟）。
# 结果：<out>/<限制>/<语料>-c<并发>[-r<重复>].json；最后调用 summarize 输出 markdown 表（<out>/summary.md）。
# 另记录每个组合下进程的线程名统计（<out>/<限制>/threads-<语料>.txt），用来核对各线程池是否按可用核数缩放。
set -euo pipefail

BIN=/data/oce-bench/bin/oce-perf
OUT=/data/oce-bench/results/scaling-$(date +%Y%m%d-%H%M%S)
LIMITS="ts:4 ts:4-5 ts:4-7 cg:200@4-7"
CORPORA="flask cc-switch cc-switch:5"
CONC="1 2 4 8"
ITER=3
INDEX_CONC=1
DATA_ROOT=/data/oce-bench/scaling-data
REPS=1
CORPUS_ROOT=/data/oce-bench/corpora
QUERIES_ROOT=/data/oce-bench/oce-py/bench/datasets

while [[ $# -gt 0 ]]; do
    case $1 in
        --bin) BIN=$2; shift 2 ;;
        --out) OUT=$2; shift 2 ;;
        --limits) LIMITS=$2; shift 2 ;;
        --corpora) CORPORA=$2; shift 2 ;;
        --conc) CONC=$2; shift 2 ;;
        --iterations) ITER=$2; shift 2 ;;
        --index-conc) INDEX_CONC=$2; shift 2 ;;
        --data-root) DATA_ROOT=$2; shift 2 ;;
        --reps) REPS=$2; shift 2 ;;
        *) echo "未知参数 $1" >&2; exit 2 ;;
    esac
done

mkdir -p "$OUT" "$DATA_ROOT"

# 把命令包进限制里执行：打印前缀命令数组到全局 WRAP。
wrap_for() {
    local spec=$1
    WRAP=()
    case $spec in
        none) ;;
        ts:*) WRAP=(taskset -c "${spec#ts:}") ;;
        cg:*)
            local body=${spec#cg:} pct=${spec#cg:} cpus=""
            if [[ $body == *@* ]]; then pct=${body%%@*}; cpus=${body#*@}; fi
            WRAP=(systemd-run --scope --quiet -p "CPUQuota=${pct}%" --)
            # 用 if 而不是 `[[ ]] && ...`：后者在 cpus 为空时以 1 结束函数，set -e 下会让整个脚本退出。
            if [[ -n $cpus ]]; then WRAP=(taskset -c "$cpus" "${WRAP[@]}"); fi
            ;;
        *) echo "未知限制 $spec" >&2; exit 2 ;;
    esac
}

# 后台采样进程线程名分布（每 2s 取一次最大值），用于核对线程池大小。
sample_threads() {
    local pidfile=$1 out=$2
    while sleep 2; do
        local pid; pid=$(cat "$pidfile" 2>/dev/null || true)
        [[ -n $pid && -d /proc/$pid ]] || continue
        for t in /proc/$pid/task/*/comm; do cat "$t" 2>/dev/null; done | sed 's/-[0-9]*$//' | sort | uniq -c | sort -k2 \
            | awk '{print $2" "$1}' >> "$out.raw"
    done
}

run_one() { # limit corpus scale conc first(0/1) rep
    local limit=$1 name=$2 scale=$3 conc=$4 first=$5 rep=$6
    local tag=${limit//[:@]/_}
    local dir=$OUT/$tag; mkdir -p "$dir"
    local label=$name; [[ $scale != 1 ]] && label=$name-x$scale
    local data=$DATA_ROOT/$tag-$label
    local queries=$QUERIES_ROOT/$name-retrieval-benchmark.jsonl
    [[ $name == flask ]] && local it=$((ITER * 3)) || local it=$ITER
    local args=(search --repo "$CORPUS_ROOT/$name" --scale "$scale" --queries "$queries"
        --search-concurrency "$conc" --iterations "$it" --concurrency "$INDEX_CONC" --data-dir "$data")
    [[ $first == 0 ]] && args+=(--reuse-index)
    local f=$dir/$label-c$conc
    [[ $REPS -gt 1 ]] && f=$f-r$rep
    wrap_for "$limit"
    echo "[$(date +%T)] $limit $label c$conc rep$rep" >&2
    local pidfile=$f.pid
    : > "$pidfile"
    # 包装命令里 pid 是 wrapper 的，子进程才是 oce-perf：用 pgrep 兜底定位。
    ( "${WRAP[@]}" "$BIN" "${args[@]}" > "$f.json" 2> "$f.err" ) &
    local wpid=$!
    ( sleep 2; while kill -0 $wpid 2>/dev/null; do
          pgrep -n -f -- "--data-dir $data( |\$)" > "$pidfile" || true
          sleep 2
      done ) &
    local spid=$!
    sample_threads "$pidfile" "$f.threads" &
    local tpid=$!
    wait $wpid || echo "  失败: $f（见 $f.err）" >&2
    kill $spid $tpid 2>/dev/null || true
    wait $spid $tpid 2>/dev/null || true
    # 线程名取各名称出现过的最大值
    if [[ -f $f.threads.raw ]]; then
        sort -k1,1 -k2,2nr "$f.threads.raw" | awk '!seen[$1]++ {print $1" "$2}' > "$f.threads"
        rm -f "$f.threads.raw"
    fi
    rm -f "$pidfile"
}

for rep in $(seq 1 "$REPS"); do
    for limit in $LIMITS; do
        for corpus in $CORPORA; do
            name=${corpus%%:*}; scale=1; [[ $corpus == *:* ]] && scale=${corpus#*:}
            first=1
            for c in $CONC; do
                run_one "$limit" "$name" "$scale" "$c" "$first" "$rep"
                first=0
            done
            label=$name; [[ $scale != 1 ]] && label=$name-x$scale
            rm -rf "$DATA_ROOT/${limit//[:@]/_}-$label"
        done
    done
done

# ---- 汇总 ----
python3 - "$OUT" > "$OUT/summary.md" <<'PY'
import glob, json, os, statistics, sys, re
out = sys.argv[1]
rows = {}
for f in sorted(glob.glob(out + "/*/*.json")):
    try:
        d = json.load(open(f))
    except Exception:
        continue
    limit = os.path.basename(os.path.dirname(f))
    m = re.match(r"(.*)-c(\d+)(?:-r\d+)?\.json$", os.path.basename(f))
    if not m: continue
    label, conc = m.group(1), int(m.group(2))
    idx = d.get("index") or {}
    for s in d.get("search", []):
        rows.setdefault((limit, label, conc, s["mode"]), []).append((s, idx))
def med(v): return statistics.median(v) if v else float("nan")
print("| 限制 | 语料 | 并发 | 方式 | p50 | p95 | p99 | qps | 审计合计 | dense |")
print("|---|---|---|---|---|---|---|---|---|---|")
for (limit, label, conc, mode), v in sorted(rows.items()):
    g = lambda k: med([s[k] for s, _ in v])
    dense = med([s["audit_stage_mean_ms"].get("dense", 0) for s, _ in v])
    print(f"| {limit} | {label} | {conc} | {mode} | {g('p50_ms'):.1f} | {g('p95_ms'):.1f} | {g('p99_ms'):.1f} | {g('qps'):.1f} | {g('audit_mean_total_ms'):.1f} | {dense:.1f} |")
print("\n索引（取每个组合第一个并发那次的内含索引阶段）：\n")
print("| 限制 | 语料 | 耗时 s | files/s | 文件 | chunk | 向量行 |")
print("|---|---|---|---|---|---|---|")
seen = {}
for f in sorted(glob.glob(out + "/*/*.json")):
    try: d = json.load(open(f))
    except Exception: continue
    idx = d.get("index")
    if not idx: continue
    limit = os.path.basename(os.path.dirname(f))
    label = re.match(r"(.*)-c\d+", os.path.basename(f)).group(1)
    seen.setdefault((limit, label), []).append(idx)
for (limit, label), v in sorted(seen.items()):
    print(f"| {limit} | {label} | {med([i['elapsed_s'] for i in v]):.2f} | {med([i['files_per_s'] for i in v]):.1f} | {v[0]['files']} | {v[0]['chunks']} | {v[0]['vector_rows']} |")
PY
echo "汇总: $OUT/summary.md" >&2
cat "$OUT/summary.md"
