#!/bin/bash
# 一键评测：run-bce.sh <flask|cc-switch> [nollm|full]
# 每次都停服务 -> 重建库 -> 重启 -> 评测，保证冷启动索引、互不污染；结果写 results/。
set -e
D=$(dirname "$(readlink -f "$0")")
. "$D/common.sh"
REPO=${1:?用法: run-bce.sh <flask|cc-switch> [nollm|full]}
MODE=${2:-nollm}
mkdir -p "$BCE_ROOT/results"
"$D/stop-bce.sh"
"$D/reset-db.sh"
"$D/start-bce.sh" "$MODE"
set -a; . "$SECRETS_ENV"; set +a
OUT="$BCE_ROOT/results/bce-$REPO-$MODE-$(date +%Y%m%d-%H%M%S).json"
"$OCE_PY" "$D/bce_eval.py" --repo "$REPO" --mode "$MODE" --out "$OUT" 2> "${OUT%.json}.log" || { tail -20 "${OUT%.json}.log"; "$D/stop-bce.sh"; exit 1; }
tail -3 "${OUT%.json}.log"
"$D/stop-bce.sh"
echo "结果: $OUT"
