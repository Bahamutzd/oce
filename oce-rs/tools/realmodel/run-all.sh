#!/usr/bin/env bash
# 顺序跑全部 8 组（实现 x 基准 x 模式）。先 flask 后 cc-switch，每个基准内先 Rust 后 Python，一次只跑一组避免抢 CPU。
# 用法: run-all.sh [impl...]（默认 rust python）。结果在 /data/oce-bench/results/real-*/summary.json
D=$(dirname "$0")
for repo in flask cc-switch; do
  for impl in ${@:-rust python}; do
    for mode in embed rerank; do
      out=/data/oce-bench/results/real-$impl-$repo-$mode
      [[ -f $out/summary.json ]] && continue
      rm -rf "$out"
      echo "$(date +%T) start $impl $repo $mode"
      bash "$D/run-realmodel.sh" "$impl" "$repo" "$mode" "$out" > /tmp/real-$impl-$repo-$mode.log 2>&1 || echo "FAILED $impl $repo $mode"
    done
  done
done
echo "$(date +%T) all done"
