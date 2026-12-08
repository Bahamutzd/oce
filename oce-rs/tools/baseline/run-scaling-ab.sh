#!/usr/bin/env bash
# 同时段 A/B：交替运行两个 oce-perf 二进制的 run-scaling 矩阵，各 N 次，最后用 scaling-compare.py 输出中位数对比。
#
# 用法: run-scaling-ab.sh <outdir> <N> <labelA=binA> <labelB=binB> [run-scaling.sh 的其它参数...]
#   例: run-scaling-ab.sh /data/oce-bench/results/ab1 3 base=/path/oce-perf-base new=/path/oce-perf-new \
#         --limits "ts:4-5" --corpora "cc-switch" --conc "1 4"
# 交替顺序 A B A B A B，使两者经历相同的机器负载与 steal；每次结果在 <outdir>/<label>-<i>/。
set -euo pipefail
OUT=${1:?outdir}; N=${2:?N}; A=${3:?labelA=bin}; B=${4:?labelB=bin}; shift 4
DIR=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$OUT"
for i in $(seq 1 "$N"); do
    for spec in "$A" "$B"; do
        label=${spec%%=*}; bin=${spec#*=}
        "$DIR/run-scaling.sh" --bin "$bin" --out "$OUT/$label-$i" "$@" > "$OUT/$label-$i.log" 2>&1 || true
    done
done
dirs() {
    local l=$1 d=()
    for i in $(seq 1 "$N"); do d+=("$OUT/$l-$i"); done
    (IFS=,; echo "${d[*]}")
}
python3 "$DIR/scaling-compare.py" "${A%%=*}=$(dirs "${A%%=*}")" "${B%%=*}=$(dirs "${B%%=*}")" | tee "$OUT/compare.md"
