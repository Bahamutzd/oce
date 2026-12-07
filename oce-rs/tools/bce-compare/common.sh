# 公共变量（被 start/stop/run 脚本 source）。均可用同名环境变量覆盖。
BCE_ROOT=${BCE_ROOT:-/data/oce-bench/bce}
BCE_BIN=${BCE_BIN:-$BCE_ROOT/bin/bce-server}
BCE_RUN=${BCE_RUN:-$BCE_ROOT/run}
BCE_PORT=${BCE_PORT:-18181}
BCE_DB=${BCE_DB:-bce_eval}
BCE_DB_URL=${BCE_DB_URL:-postgres://oce:oce_test@127.0.0.1:5432/$BCE_DB?sslmode=disable}
BCE_ADMIN_USER=admin
BCE_ADMIN_PASS=${BCE_ADMIN_PASS:-bce-eval-admin-pass-2026}
# 评测专用固定密钥：只加密本机评测库里的语料，无敏感性。
BCE_ENC_KEY=${BCE_ENC_KEY:-bce-eval-encryption-key-not-secret}
SECRETS_ENV=${SECRETS_ENV:-/data/oce-bench/oce-secrets/siliconflow.env}
OCE_PY=${OCE_PY:-/data/oce-bench/oce-py/.venv/bin/python}
mkdir -p "$BCE_RUN"
