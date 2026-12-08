#!/bin/bash
# 按 PID 停止 BCE（不使用 pkill）。
. "$(dirname "$0")/common.sh"
PID=$(cat "$BCE_RUN/bce.pid" 2>/dev/null)
if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
  kill "$PID"; for i in $(seq 20); do kill -0 "$PID" 2>/dev/null || break; sleep 0.5; done
  kill -0 "$PID" 2>/dev/null && kill -9 "$PID"
  echo "BCE 已停止 pid=$PID"
else echo "BCE 未运行"; fi
rm -f "$BCE_RUN/bce.pid"
