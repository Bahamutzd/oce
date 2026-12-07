# OCE 黑盒 HTTP 契约测试

只通过 HTTP 访问服务，验证 Rust 版与 Python 版对外接口兼容（依据 `docs/rust-rewrite-plan.md` §3）。
依赖：`pytest`、`httpx`。

## 环境变量

| 变量 | 说明 | 默认 |
|---|---|---|
| `OCE_CONTRACT_BASE_URL` | 服务地址（`run-contract.sh` 的第一个参数会覆盖它） | `http://127.0.0.1:8986` |
| `OCE_CONTRACT_API_KEY` | 数据面 key | `test-key` |
| `OCE_CONTRACT_ADMIN_KEY` | admin key；不设则回落到数据面 key | 空 |
| `OCE_CONTRACT_HOT_CONFIG=1` | 运行热改用例（目标实例须启用热改，Python 为 `OCE_BENCH_HOT_CONFIG=allow`） | 未设（跳过） |
| `OCE_CONTRACT_HOT_CONFIG_DISABLED=1` | 目标实例未启用热改，验证 GET/POST 返回 409 | 未设 |

## 运行

```bash
# 普通实例（热改用例会被跳过）
./run-contract.sh http://127.0.0.1:18986
# 热改实例（只跑热改用例）
OCE_CONTRACT_HOT_CONFIG=1 ./run-contract.sh http://127.0.0.1:18994 test_hot_config.py
# 验证未启用热改时的 409
OCE_CONTRACT_HOT_CONFIG_DISABLED=1 ./run-contract.sh http://127.0.0.1:18986 test_hot_config.py
```

服务需要配置好 embedding / rerank（可用 `oce-fake-model` 替身），且关闭 LLM intent
（`RETRIEVAL_INTENT_PROVIDER_ENABLED=false`），检索用例才稳定。

## 生成 Python 基准

在测试机上：`./start-python-oce.sh start` 启动 fake-model（18990）、普通实例（18986）、
热改实例（18994）；跑完 `./start-python-oce.sh stop`（按记录的 PID 关闭）。
`PYTHON` 环境变量可指定带 pytest/httpx 的解释器，例如 `/data/oce-bench/oce-py/.venv/bin/python`。

## 约定

- 只对「Python 与 Rust 都应成立」的行为写断言；Python 特有细节（如 422 的 msg 原文、
  `detail` 具体结构）不断言。422 校验错误只断言状态码，唯一例外是 bucket 非法时 `detail` 为字符串、
  热改错误时 `detail.code` 为 `HOT_CONFIG_*`。
- 400/404 错误只断言 `detail` 文本包含错误码（`INVALID_CHECKPOINT_TOKEN`、`NEEDS_RESET`、`SCOPE_REQUIRED`）。
- 凭据用例创建的凭据均为 `disabled` 状态并在结束时删除，不影响服务的 embedding 池。
- 检索用例上传后轮询（最长约 30s）等待异步索引完成。

- `OCE_CONTRACT_RETRY_500`（默认 2）：遇 500 自动重试次数。Python 版在后台索引并发时偶发 SQLite 500，
  验证 Rust 版时建议设为 0，以暴露任何 500。
