#!/bin/bash
# 启动 BCE。用法：start-bce.sh [nollm|full]   （默认 nollm）
#   nollm：与 OCE 同条件——只保留 嵌入 + 重排 两条模型通路；
#          查询扩展/宽泛模式分解/prompt enhancer/chunk 摘要全部关闭
#   full ：BCE 默认全功能——额外启用 LLM（SiliconFlow 的 Qwen2.5-7B-Instruct）
# 凭据只从 $SECRETS_ENV 读入并映射成 BCE 的变量名，不打印、不落盘。
set -e
. "$(dirname "$0")/common.sh"
MODE=${1:-nollm}
if [ -f "$BCE_RUN/bce.pid" ] && kill -0 "$(cat "$BCE_RUN/bce.pid")" 2>/dev/null; then
  echo "BCE 已在运行 pid=$(cat "$BCE_RUN/bce.pid")"; exit 0
fi
set -a; . "$SECRETS_ENV"; set +a
BASE=${EMBED_ENDPOINT%/embeddings}            # BCE 要 /v1 根地址，自己拼 /embeddings、/rerank
export BCE_ADDR=":$BCE_PORT"
export BCE_DATABASE_URL="$BCE_DB_URL"
export BCE_ENCRYPTION_KEY="$BCE_ENC_KEY"
export BOOTSTRAP_ADMIN_USERNAME=$BCE_ADMIN_USER BOOTSTRAP_ADMIN_PASSWORD=$BCE_ADMIN_PASS
export DEMO_DATA=false COOKIE_SECURE=false
export MODEL_API_KEY="$EMBED_API_KEY"
export EMBEDDING_PROVIDER=openai-compatible EMBEDDING_URL="$BASE"
export EMBEDDING_MODEL="$EMBED_MODEL" EMBEDDING_DIMENSIONS="${EMBED_DIMENSIONS:-1024}"
export RERANKER_MODEL="$RERANK_MODEL"
unset BCE_REDIS_ADDR                          # 无 Redis：检索缓存与跨请求缓存均不启用
if [ "$MODE" = full ]; then
  export ENHANCER_URL="$BASE" ENHANCER_MODEL=Qwen/Qwen2.5-7B-Instruct SUMMARY_MODEL=Qwen/Qwen2.5-7B-Instruct
else
  # LLM 关闭：enhancer 指向必拒绝的本地端口（BCE 的 URL 为空会回落默认云端地址，无法留空），
  # 查询扩展/分解请求秒级失败并退化；chunk 摘要由 SUMMARY_MODEL=none 关闭
  export ENHANCER_URL=http://127.0.0.1:9/v1 ENHANCER_MODEL=none SUMMARY_MODEL=none
fi
cd "$BCE_RUN"          # 工作目录无 .env，避免被 dotenv 干扰
setsid nohup "$BCE_BIN" >"$BCE_RUN/bce.log" 2>&1 </dev/null &
echo $! >"$BCE_RUN/bce.pid"
echo "$MODE" >"$BCE_RUN/bce.mode"
for i in $(seq 60); do
  curl -sf "http://127.0.0.1:$BCE_PORT/health" >/dev/null && { echo "BCE 就绪 mode=$MODE pid=$(cat "$BCE_RUN/bce.pid")"; exit 0; }
  sleep 1
done
echo "BCE 启动超时，见 $BCE_RUN/bce.log" >&2; tail -20 "$BCE_RUN/bce.log" >&2; exit 1
