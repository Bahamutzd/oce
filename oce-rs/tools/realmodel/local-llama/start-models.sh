#!/usr/bin/env bash
# 在测试机上启动 llama-server：嵌入 19094，（可选）rerank 19097 + sigmoid 代理 19095。
# PID 写入 /tmp/realmodel-pids。用法: start-models.sh [rerank]
# 线程数取 4：测试机与其它任务共享，8 线程自旋反而更慢（实测 4 线程约 500 token/s，8 线程抖动到 130-640）。
# 想换 Qwen3-Embedding-0.6B：EMBED_GGUF=Qwen3-Embedding-0.6B-Q8_0.gguf POOLING=last start-models.sh
# （CPU 实测仅约 40 token/s，flask 都要数小时，见 README）
set -euo pipefail
R=/data/oce-bench
LS=$R/llama.cpp/build/bin/llama-server
: > /tmp/realmodel-pids
EMBED_GGUF=${EMBED_GGUF:-bge-small-en-v1.5-Q8_0.gguf}
POOLING=${POOLING:-cls}
# bge-small 训练上下文仅 512：-c = 槽数 x 512；-b/-ub 需 >= 单条输入 token 数。
nohup $LS -m $R/models/$EMBED_GGUF --embedding --pooling $POOLING \
  --host 127.0.0.1 --port 19094 -c 1024 -np 2 -b 512 -ub 512 -t 4 --alias bge-small-en-v1.5 \
  > /tmp/llama-embed.log 2>&1 &
echo $! >> /tmp/realmodel-pids
if [[ ${1:-} == rerank ]]; then
  nohup $LS -m $R/models/jina-reranker-v1-turbo-en-Q8_0.gguf --reranking \
    --host 127.0.0.1 --port 19097 -c 32768 -np 2 -b 16384 -ub 16384 -t 4 \
    > /tmp/llama-rerank.log 2>&1 &
  echo $! >> /tmp/realmodel-pids
  nohup python3 "$(dirname "$0")/rerank_proxy.py" 19095 19097 > /tmp/rerank-proxy.log 2>&1 &
  echo $! >> /tmp/realmodel-pids
fi
for p in 19094 $([[ ${1:-} == rerank ]] && echo 19097); do
  for _ in $(seq 1 120); do curl -fs -o /dev/null http://127.0.0.1:$p/health && break; sleep 1; done
done
echo started; cat /tmp/realmodel-pids
