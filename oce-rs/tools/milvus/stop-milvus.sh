#!/usr/bin/env bash
# 停止并删除 Milvus 容器；加 --purge 同时删除数据目录（保留镜像）。
set -euo pipefail
NAME="${MILVUS_NAME:-oce-milvus}"
DATA="${MILVUS_DATA_DIR:-/data/oce-bench/milvus/data}"
podman rm -f "$NAME" >/dev/null 2>&1 || true
if [ "${1:-}" = "--purge" ]; then rm -rf "$DATA"; echo "已删除 $DATA"; fi
echo "Milvus 已停止"
