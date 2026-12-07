# OCE Rust 重写：技术可行性分析与任务拆分

> 状态：草案（2026-12-07）。基线为 Python v0.3.1（`b4c5030`）。
> 本文是重写的单一事实源：范围、契约、阶段、验收口径都以此为准，偏离需先改本文。

## 1. 结论

**可行，建议做，但按"契约兼容 + 分阶段替换"推进，不做一次性大爆炸重写。**

- 规模：Python 源码约 2.3 万行（含 bench 约 4.2k 行），测试约 1.6 万行。服务本体（去掉 bench）约 1.9 万行，
  Rust 预计 2.0–2.5 万行（类型/错误处理更冗长，但 bus/compat/DI 胶水会消失）。
- 收益集中在三处，均已被代码调查证实：
  1. **常驻内存**：pymilvus + grpc + numpy + langchain + tree-sitter-language-pack + pydantic 的进程基线，
     加上 CI 中"tree-sitter 语言包 + Milvus Lite 同进程累积吃掉 10GB+"的已知问题（`.github/workflows/ci.yml`）。
  2. **事件循环阻塞**：切块（tree-sitter 遍历 + numpy 前缀和 + langchain 递归切分）、路径索引同步
     pymilvus 调用、正则符号提取、resource_sampler 的同步 `os.walk`，全部跑在 API 共用的单个 asyncio
     循环里；索引期间检索 p99 会被拖垮。Rust 用 `spawn_blocking`/rayon + 多核即可根除。
  3. **索引 CPU 吞吐**：切块 CPU 部分预期 5–20 倍提升（端到端仍受嵌入服务约束）。
- **单次检索 p50 收益有限**（预估 5–15%）：主耗时在外部 embedding / Milvus / rerank / LLM。
  不应以"检索变快"作为卖点，而以"内存、稳定性、并发下尾延迟、索引吞吐"为卖点。
- 不少热点是**设计问题**（N+1 SQL、同一查询重复 embed、符号重复提取、每次 LLM 调用新建 HTTP
  client、超大 `blob_name in [...]` 过滤串）。重写时顺手修，但评估收益时与"语言收益"分开计量。

## 2. 两个硬缺口（决定架构）

| 缺口 | 事实 | 决策 |
|---|---|---|
| **Milvus Lite 无 Rust 等价物** | 个人模式用 pymilvus 拉起嵌入式 Lite 进程，Rust 既无绑定也无 HTTP 可调；Lite 本身只做 FLAT 暴力检索 | 个人模式向量后端改为**嵌入式存储**（首选 sqlite-vec / 自研 SQLite BLOB + SIMD 暴力检索，与元数据同库同事务；备选 usearch/hnsw_rs）。已有个人库需**一次性重嵌入**（`chunks.content` 在 SQL 里完整保存，可重建） |
| **切块结果需逐字节一致** | `content_hash`/`chunk_id`（Milvus 主键）/`symbol_occurrences` 都由切块结果派生；切点偏差 = 全量重嵌入 | 以**差分测试**为门禁：Python 作 oracle 批量产出 golden，Rust 分层比对。grammar 二进制与 Python 侧对齐（见 §5.2）。有意修复的差异（如 C# grammar 名 bug）进白名单 |

服务模式向量：**Milvus REST v2**（reqwest，可控、无 gRPC 依赖）为主，接口抽象成 trait，必要时再换 gRPC。

## 3. 必须兼容的对外契约

以下任意一项不兼容即视为回归（详细字段清单见各阶段任务的验收用例）：

1. **数据面 5 个端点**：`/find-missing`、`/batch-upload`、`/agents/codebase-retrieval`、`/checkpoint-blobs`、
   `/agents/blob-status`。字段名（含 `mem_object_names`/`unknown_memory_names` 这类不对称命名）、默认值、
   null 归一、`min_length`、忽略多余字段；400/404/422/503(`Retry-After: 0`)；detail 为 `"[CODE] message"`。
2. **鉴权**：`Authorization: Bearer <key>` 精确前缀、常量时间比较、admin 回落 `API_KEY`、401 的 OpenAI 风格嵌套错误体；
   `/health`、`/version` 公开。
3. **算法与格式**：`blob_name = sha256(path + content)`（无分隔符，小写 hex）；checkpoint token `<uuid hex>:<version>`；
   `formatted_retrieval` 文本（`Path:`/`Lines:` 头、`{lineno:>6}\t{line}`、Python `splitlines()` 语义）。
4. **环境变量**：全部名称、默认值、取值范围、布尔解析；CWD `.env`（DB/RERANK/LLM/CHUNK/RETRIEVAL 组另读 `.env.local`）；
   SQLAlchemy 风格 `DB_URL`（剥 `+asyncpg`/`+aiosqlite`）；`MILVUS_ENDPOINT` 可为本地路径；启动硬校验
   `EMBED_DIMENSIONS == MILVUS_DENSE_DIM`、`CHUNK_RECURSIVE_OVERLAP < SIZE`。
5. **CLI**：`oce serve/init/version` 参数、默认值、输出文案、退出码；`-v/-vv` 只能放子命令前；个人模式 env 分层顺序。
6. **`/admin/*`**：全部路由、201/204/404/409/422、clamp 规则、UTC 时间输出 `Z`、null 不省略（官方 admin 面板依赖）。
7. **L0 热改**：`OCE_BENCH_HOT_CONFIG=allow` 闸门、`HOT_*` 白名单、generation 单调、effective 的 JSON 类型、422 detail 字典。
8. **数据库 schema**：沿用 alembic head（`e2f4a6c8d0b1`）的表结构与 `oce_alembic_version`，Rust 迁移以其为基线，
   使 Python/Rust 可指向同一个 PG 库滚动切换。
9. **Redis 队列键布局**：`{name}` LIST / `{name}:processing` LIST / `{name}:pending` SET，便于过渡期混跑 worker。
10. **框架行为**：body 不限大小（axum 默认 2MB 必须放开）；404/405 返回 `{"detail": ...}`；422 尽量保持 `detail[].loc/msg/type`。

## 4. 技术选型

| 领域 | Python | Rust |
|---|---|---|
| HTTP | FastAPI + uvicorn | axum + tower-http（cors/trace/limit） |
| 运行时 | asyncio 单循环 | tokio 多线程；CPU 任务 `spawn_blocking`/rayon |
| 配置 | pydantic-settings | serde + dotenvy，自写按组前缀加载与范围校验（保持 env 名不变） |
| 关系库 | SQLAlchemy async（PG/SQLite） | sqlx（`postgres`、`sqlite`），仓储 trait 下双实现，**不用 AnyPool** |
| 迁移 | alembic | `sqlx::migrate!` 双目录；首启识别 `oce_alembic_version=e2f4a6c8d0b1` 自动 stamp 基线 |
| 向量（服务） | pymilvus Async/ORM | Milvus REST v2（reqwest） |
| 向量（个人） | Milvus Lite | 嵌入式 SQLite 向量表 + SIMD 暴力检索（与 Lite FLAT 等价） |
| 队列 | redis-py + Lua | redis-rs（tokio + ConnectionManager），`BLMOVE` 替代 `BRPOPLPUSH`，Script 走 EVALSHA |
| 模型调用 | openai SDK + httpx | reqwest 单例 Client（连接复用）；显式复刻 SDK `max_retries=2` 指数退避、429 重试 |
| 热重载 | 引用计数 + retire/drain | `ArcSwap<RetrievalStack>`，在途请求持有旧 `Arc` 自然排空 |
| 切块 | tree-sitter 0.25.2 + language-pack 1.14.3 + langchain | tree-sitter 0.25.x + 对齐 grammar；langchain `RecursiveCharacterTextSplitter` 精确移植 |
| 正则 | `re`（含 lookaround） | `regex`；含 lookaround 的模式用 `fancy-regex` 或手写 |
| 监控 | psutil + loguru | sysinfo + tracing/tracing-appender（按大小轮转用 file-rotate） |
| 用量记账 | ContextVar | `tokio::task_local!`（spawn 边界显式传递） |

## 5. 关键风险与对策

### 5.1 Python 字符串语义（贯穿全仓）
- 所有字符预算按 **code point**（`len`）：`max_context_chars`、`snippet_chars`、`max_input_chars`、rerank 预算、切块 6000/300/700。
- NWS 尺寸按 **UTF-8 字节**（AST 1500 / 4020）——两种单位不能统一。
- `str.splitlines()` 还会在 `\r \x0b \x0c \x1c-\x1e \x85 \u2028 \u2029` 断行并丢弃末尾空元素；Rust `.lines()` 不同。
- `strip/isspace/isalnum/lower` 的 Unicode 定义差异。
- 对策：`oce-pystr` 小 crate 统一实现这些语义并带属性测试。

### 5.2 tree-sitter grammar 对齐
- Python 侧 grammar 由 language-pack 1.14.3 **运行时联网下载**（离线即静默退化为兜底；JSP 构造会直接崩）。
- 对齐路径：Rust 使用 tree-sitter 0.25.x，grammar 取 language-pack 1.14.3 固定的同一批 rev 源码在构建期编译
  （vendor，32 个：31 语言 + html），**不依赖 crates.io 上版本各异的 grammar crate**；kotlin(fwcd)、lua(MunifTanjim)、
  zig(maxxnino)、nim、clojure(sogaiu)、perl、dart、dockerfile 等 crates.io 版本不可用或不同源，必须 vendor。
- `.ts` 使用 TSX grammar、`jsx` 使用 javascript grammar 等 bug 级行为照搬。
- 疑似 C# 因 grammar 名 `c_sharp` 不存在而一直走兜底——需在 oracle 环境实测确认后决定"照搬"或"修复并全量重嵌 C#"。

### 5.3 双方言 SQL 与 SQLite 并发
- `IN` 绑定：PG `= ANY($1)`，SQLite `json_each(?)`；多行插入按绑定参数上限分批（现在未分批）。
- Python 下 SQLite 用 StaticPool 单连接；Rust 用连接池需 `busy_timeout` + 写串行化，否则 `SQLITE_BUSY`。
- SQLite 未开外键，`symbol_occurrences`/`blob_staging` 有孤儿行；Rust 版开启 FK 前需一次清理迁移。

### 5.4 现有怪异行为的取舍（需逐条拍板，默认"先照搬、后单独修"）
- checkpoint version 被忽略且 `apply_checkpoint` 无锁 → 并发丢更新。
- API rerank 先截到 10 条，使 LLM 重排 `max_candidates=50` 实际失效。
- `batch-upload` 带 checkpoint 时不返回新 token。
- 路径索引过滤表达式未校验 blob_name；空 scope 变全库搜索。
- 配置代理时 LLM 请求 `verify=False`。
- `MONITORING_FLUSH_MAX_BUFFER` 文档说"立即 flush"，实际丢最旧。

原则：**与检索结果/评测分数相关的行为一律先照搬**，以 bench 分数无回归为准；安全类问题（`verify=False`、表达式注入）直接修。

## 6. 架构（Cargo workspace）

```
oce-rs/
  Cargo.toml                    # workspace
  crates/
    oce-pystr/                  # Python 字符串语义：splitlines/strip/len(code point)/isspace...
    oce-domain/                 # 纯领域：Blob/Chain/Chunk、intent 规则、retrieval 管线、selector、formatter、source_filter
    oce-chunk/                  # 切块：cast(astchunk)、recursive(langchain 移植)、markdown/vue/jsp、symbol_extractor、path_document
    oce-grammars/               # vendored tree-sitter grammar 源码 + build.rs（cc 编译）
    oce-store/                  # sqlx 仓储（pg/sqlite）、迁移、报表
    oce-vector/                 # VectorIndex trait：milvus REST / 嵌入式 SQLite 向量
    oce-providers/              # embedder/reranker/LLM/TypeSafe intent、凭据解析、限流、重试
    oce-queue/                  # Redis 队列 + 进程内实现
    oce-app/                    # 应用层：commands/queries、worker、reconfigure、container 装配
    oce-server/                 # axum 路由、DTO、鉴权、中间件、CLI（bin: oce）
  tests/contract/               # 黑盒 HTTP 契约测试（base_url 参数化，可同时跑 Python 与 Rust）
  tools/oracle/                 # Python oracle 脚本：批量产出切块/意图/格式化 golden
```

依赖方向沿用 Python 版：`pystr <- domain <- (chunk, store, vector, providers, queue) <- app <- server`。
bench（`oce bench`）**保留为 Python 工具**，仅通过 HTTP 驱动 Rust 服务；`serve/reset` 改为拉起/清理外部进程。

## 7. 阶段与任务拆分

每个阶段都有独立可验证的产物；阶段之间以测试门禁衔接。估时按单人全职粗估。

### P0 基础设施（约 3 天）
- [ ] P0.1 新建 `oce-rs/` workspace 骨架、rustfmt/clippy 配置、`oce --version`。
- [ ] P0.2 GitHub Actions `rust.yml`：fmt / clippy `-D warnings` / test / release 构建（linux x86_64 musl 或 gnu），
      产物上传 artifact；`paths` 过滤只在 `oce-rs/**` 变更时触发。
- [ ] P0.3 测试机（8 核）工作目录、Python oracle 环境（uv sync + 预热 grammar 缓存）、两份评测语料（flask、cc-switch，钉 commit）。
- [ ] P0.4 **Python 基线测量**：个人模式空载 RSS、索引两份语料的 RSS 峰值/耗时、切块 CPU 耗时、检索 p50/p99（假嵌入服务）。

### P1 契约测试与 oracle（约 4 天）
- [ ] P1.1 `tests/contract`：把 `tests/unit/api` 中可黑盒化的用例改写成 HTTP 契约测试（鉴权、5 个数据面端点、admin 凭据 CRUD、
      reports 参数、热改端点）；先对 Python 服务跑绿。
- [ ] P1.2 假 OpenAI 兼容服务（embeddings 返回确定性向量、rerank、chat），供契约测试与基线测量使用，测试零外部依赖。
- [ ] P1.3 `tools/oracle`：Python 侧批量导出 golden（JSONL）：切块分层结果（AST 窗口 → merge → 最终 `(start,end,type,sha256)`）、
      langchain pieces、markdown/vue/jsp 边界、symbol 记录、path document、intent 信号与判定、formatter 输出。

### P2 纯计算核心（约 10 天）
- [ ] P2.1 `oce-pystr` + 属性测试（对拍 Python）。
- [ ] P2.2 `oce-grammars`：vendor 32 个 grammar（按 language-pack 1.14.3 固定 rev），build.rs 编译；L0 解析树差分。
- [ ] P2.3 cAST（astchunk_builder/astchunk/cast_chunker）移植；L1/L2/L3 差分。
- [ ] P2.4 RecursiveChunker（langchain `RecursiveCharacterTextSplitter` + `from_language` 分隔符表精确移植）。
- [ ] P2.5 Markdown（langchain `ExperimentalMarkdownSyntaxTextSplitter` 移植）、Vue/Svelte、JSP。
- [ ] P2.6 symbol_extractor、path_document_builder、source_filter、lang 映射。
- [ ] P2.7 intent（patterns/signals/rules/resolver/taxonomy）、query_classifier、query_planner、clause split；对拍
      `tests/data/intent-benchmark.jsonl` 与 `test_intent_*` 用例。
- [ ] P2.8 selector、formatter、source priority、RRF 融合、exact 合并、promote。
- 门禁：两份语料 + 对抗样本的切块差分 **100% 一致**（白名单除外），intent 判定 100% 一致。

### P3 存储层（约 7 天）
- [ ] P3.1 sqlx 双方言仓储：Blob/Chain/Chunk/Symbol/Credential/Metrics；批量插入分批；`= ANY` / `json_each`。
- [ ] P3.2 迁移：以 alembic head 为基线的 sqlx migrations（pg/sqlite 各一套）+ 旧库 stamp 识别；对同一 PG 库 Python/Rust 互读互写测试。
- [ ] P3.3 VectorIndex trait；Milvus REST v2 实现（chunks + paths 两个 collection，schema 与 Python 一致，含索引参数）。
- [ ] P3.4 嵌入式向量实现（SQLite 内存映射向量 + SIMD cosine top-k + blob_name 集合过滤），个人模式默认。
- [ ] P3.5 Redis 队列（键布局兼容）+ 进程内队列；worker。

### P4 模型调用与应用层（约 7 天）
- [ ] P4.1 embedder（分段 8000/400、组批 32/32000、并发 4、加权平均 + L2 归一、维度校验）、reranker、LLM chat（thinking/reasoning 注入）、
      TypeSafe intent；重试/超时/限流语义按调查结论复刻；共享 reqwest Client。
- [ ] P4.2 model_credentials 解析（kind + active + 最小 priority，env 回落）、两阶段 reload、`ArcSwap` 热替换。
- [ ] P4.3 应用层：ingest / embed_pending / checkpoint / scope / search / gc / requeue / queue_admin / reconfigure（HOT_* 白名单）。
- [ ] P4.4 用量记账与监控旁路（有界 mpsc + 批量 INSERT；sampler；cleanup；报表 SQL 聚合）。

### P5 HTTP 服务与 CLI（约 5 天）
- [ ] P5.1 axum 路由 + DTO（serde 默认值/null 归一/min_length）、鉴权、错误映射、CORS、指标中间件、body 不限大小。
- [ ] P5.2 配置加载（env 组前缀、`.env`/`.env.local` 组差异、范围校验）、日志（stderr + 文件轮转）。
- [ ] P5.3 CLI：`oce serve/init/version`（个人模式默认值注入、迁移、env 模板）。
- 门禁：`tests/contract` 对 Rust 服务全绿。

### P6 端到端验证与切换（约 5 天）
- [ ] P6.1 bench 解耦：`oce bench` 去掉对服务端内部模块的 import，`serve` 改为拉起 Rust 二进制；`reset` 走存储布局约定。
- [ ] P6.2 两份基准在 8 核测试机上 Python vs Rust 同配置对跑：分数（Top-1 / nDCG@10）**不低于 Python 基线**。
- [ ] P6.3 性能对比报告：空载/索引峰值 RSS、索引耗时、并发检索 p50/p99（索引进行中）。
- [ ] P6.4 Dockerfile（多阶段构建，distroless/slim）、release workflow（二进制 + 镜像）、README 更新、个人库重嵌入迁移指引。

**合计约 41 人日**（不含评审与返工缓冲；建议按 1.3 系数预留）。P2 与 P3 可并行。

## 8. 编译与测试流程

- **编译**：推送到 `https://github.com/Bahamutzd/oce.git`，由 GitHub Actions `rust.yml` 构建；release 二进制作为 artifact 下载到测试机。
  测试机也装有 Rust 工具链（rsproxy 镜像）用于快速迭代编译，但**以 Actions 产物为准**。
- **测试机**：天翼云 8 核 16GB（Ubuntu 24.04），经本机反向隧道 `/root/.claude/bench-ssh.sh` 访问；联通 ECS 为备用跳板。
  工作目录 `/data/oce-bench/`：`oce-py/`（Python 基线与 oracle）、`oce-rs/`（Rust 构建产物）、`corpora/`（评测语料）。
- **嵌入服务**：契约测试与性能测试用确定性假服务；检索质量对比（P6.2）需真实嵌入/rerank 服务，凭据只经
  `bench/profiles/secrets.env` 或环境变量注入，不入库、不进日志。
