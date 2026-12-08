#!/bin/bash
# 重建评测库 bce_eval（含 pgvector 扩展）。必须在 BCE 停止后执行。
set -e
. "$(dirname "$0")/common.sh"
sudo -u postgres psql -q -c "DROP DATABASE IF EXISTS $BCE_DB WITH (FORCE)"
sudo -u postgres psql -q -c "CREATE DATABASE $BCE_DB OWNER oce"
sudo -u postgres psql -q -d "$BCE_DB" -c "CREATE EXTENSION IF NOT EXISTS vector"
echo "db $BCE_DB reset"
