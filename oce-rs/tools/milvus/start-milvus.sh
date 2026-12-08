#!/usr/bin/env bash
# 以 podman 启动 Milvus 单机版（内嵌 etcd + 本地存储），REST v2 监听 19530。
# 环境变量：MILVUS_IMAGE、MILVUS_DATA_DIR、MILVUS_CPUSET、MILVUS_MEMORY、MILVUS_NAME。
# 默认关闭 growing segment 的临时索引（IVF_FLAT_CC，nprobe=16，recall@30 约 0.91 且忽略 ef）：OCE 数据量小、
# 写后立即检索，临时索引会让检索比嵌入式精确扫描低 1-3 个得分点；关闭后未封存的段走暴力精确搜索。MILVUS_INTERIM_INDEX=true 可恢复。
set -euo pipefail
IMAGE="${MILVUS_IMAGE:-docker.m.daocloud.io/milvusdb/milvus:v3.0.0}"
DATA="${MILVUS_DATA_DIR:-/data/oce-bench/milvus/data}"
NAME="${MILVUS_NAME:-oce-milvus}"
CPUSET="${MILVUS_CPUSET:-0-3}"
MEM="${MILVUS_MEMORY:-4g}"

mkdir -p "$DATA"
# 官方 standalone_embed.sh 的内嵌 etcd 配置
cat > "$DATA/embedEtcd.yaml" <<YAML
listen-client-urls: http://0.0.0.0:2379
advertise-client-urls: http://0.0.0.0:2379
quota-backend-bytes: 4294967296
auto-compaction-mode: revision
auto-compaction-retention: '1000'
YAML
podman rm -f "$NAME" >/dev/null 2>&1 || true
# --network host：不创建网桥/iptables 规则；seccomp=unconfined 与官方脚本一致。
podman run -d --name "$NAME" --network host \
  --cpuset-cpus "$CPUSET" --memory "$MEM" \
  --security-opt seccomp:unconfined --user 0:0 \
  -e ETCD_USE_EMBED=true \
  -e ETCD_DATA_DIR=/var/lib/milvus/etcd \
  -e ETCD_CONFIG_PATH=/milvus/configs/embedEtcd.yaml \
  -e COMMON_STORAGETYPE=local \
  -e DEPLOY_MODE=STANDALONE \
  -e QUERYNODE_SEGCORE_INTERIMINDEX_ENABLEINDEX="${MILVUS_INTERIM_INDEX:-false}" \
  -v "$DATA:/var/lib/milvus" \
  -v "$DATA/embedEtcd.yaml:/milvus/configs/embedEtcd.yaml" \
  "$IMAGE" milvus run standalone >/dev/null

echo "等待 Milvus 就绪 ..."
for _ in $(seq 1 120); do
  if curl -fsS http://127.0.0.1:9091/healthz >/dev/null 2>&1; then
    echo "Milvus 已就绪：http://127.0.0.1:19530"; exit 0
  fi
  sleep 2
done
echo "Milvus 启动超时，查看日志：podman logs $NAME" >&2; exit 1
