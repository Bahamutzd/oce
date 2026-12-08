#!/bin/bash
# 用最终版二进制 + 硅基流动真实模型测 flask / cc-switch 的索引耗时（全新数据目录）。
set -u
ROOT=/data/oce-bench; PORT=19287
for repo in flask cc-switch; do
  DATA=$ROOT/work/idx-$repo; rm -rf $DATA; mkdir -p $DATA
  (
    export API_KEY=sk-oce-baseline LLM_API_KEY=sk-unused RETRIEVAL_INTENT_PROVIDER_ENABLED=false
    set -a; . $ROOT/oce-secrets/siliconflow.env; set +a
    cd $ROOT/oce-py
    mapfile -t E < <(.venv/bin/python $ROOT/realmodel/bench-env.py $ROOT/realmodel/profile-embed.toml idx $DATA)
    exec env "${E[@]}" $ROOT/ab/oce-new serve --data-dir $DATA --host 127.0.0.1 --port $PORT > $DATA/server.log 2>&1
  ) &
  SP=$!
  for _ in $(seq 60); do curl -fs http://127.0.0.1:$PORT/health >/dev/null && break; sleep 0.5; done
  (cd $ROOT/oce-py && .venv/bin/python $ROOT/realmodel/index-time.py http://127.0.0.1:$PORT $repo)
  kill $SP; wait $SP 2>/dev/null; rm -rf $DATA
done
