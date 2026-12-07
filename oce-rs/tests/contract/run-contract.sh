#!/usr/bin/env bash
# 用法：run-contract.sh <base_url> [pytest 参数...]
# 环境变量：OCE_CONTRACT_API_KEY（默认 test-key）、OCE_CONTRACT_ADMIN_KEY、OCE_CONTRACT_HOT_CONFIG=1、PYTHON（默认 python3）
set -euo pipefail
BASE_URL="${1:?用法: run-contract.sh <base_url> [pytest 参数...]}"
shift || true
HERE="$(cd "$(dirname "$0")" && pwd)"
export OCE_CONTRACT_BASE_URL="$BASE_URL"
export OCE_CONTRACT_API_KEY="${OCE_CONTRACT_API_KEY:-test-key}"
# 显式给了测试文件/节点 id 时只跑它们，否则跑整个目录
TARGET=("$HERE")
for a in "$@"; do case "$a" in *.py*) TARGET=();; esac; done
cd "$HERE"
exec "${PYTHON:-python3}" -m pytest "${TARGET[@]}" -p no:cacheprovider -q "$@"
