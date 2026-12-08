#!/usr/bin/env bash
# 按 PID 精确关闭 llama-server。
[[ -f /tmp/realmodel-pids ]] && xargs -r kill < /tmp/realmodel-pids; : > /tmp/realmodel-pids
