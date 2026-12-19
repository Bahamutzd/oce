# OCE Rust 重写：技术可行性分析与任务拆分

> 状态：草案（2026-12-07）。基线为 Python v0.3.1（`b4c5030`）。
> 本文是重写的单一事实源：范围、契约、阶段、验收口径都以此为准，偏离需先改本文。
>
> **约束前提（2026-12-07 确认）**：项目尚未投入使用，没有存量索引、数据库或在用部署需要迁移。
> 因此 Rust 版不追求内部实现与 Python 逐字节一致，只保留对外接口（§3），内部可自由重新设计。

## 1. 结论

**可行，建议直接重写：对外接口保持兼容，内部按 Rust 习惯重新设计，用评测分数做质量门禁。**

- 规模：Python 源码约 2.3 万行（含 bench 约 4.2k 行），测试约 1.6 万行。服务本体（去掉 bench）约 1.9 万行，
  Rust 预计 1.8–2.2 万行（类型/错误处理更冗长，但 bus/compat/DI 胶水与 Python 兼容层会消失）。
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
  client、超大 `blob_name in [...]` 过滤串）。重写时直接修，但评估收益时与"语言收益"分开计量。

## 2. 唯一的硬缺口：个人模式向量存储

| 事实 | 决策 |
|---|---|
| 个人模式用 pymilvus 拉起嵌入式 Milvus Lite 进程；Rust 既无绑定也无 HTTP 可调；Lite 本身只做 FLAT 暴力检索 | 个人模式改为**嵌入式向量存储**：向量以 BLOB 存在同一个 SQLite 库，启动时载入内存，SIMD cosine 暴力 top-k（与 Lite FLAT 等价，单机万级到十万级 chunk 足够）。服务模式走 **Milvus REST v2**（reqwest）。两者实现同一个 `VectorIndex` trait |

切块**不要求**与 Python 逐字节一致：切块质量以评测分数（bench Top-1 / nDCG@10）不低于 Python 基线为准。

## 3. 保留的对外接口

客户端（MCP 插件、`oce bench`、官方 admin 面板）都只通过下列接口与服务交互，保留它们即可让现有工具直接驱动
Rust 版，并用同一套评测对比两版质量。任一项不兼容视为回归：

1. **数据面 5 个端点**：`/find-missing`、`/batch-upload`、`/agents/codebase-retrieval`、`/checkpoint-blobs`、
   `/agents/blob-status`。字段名（含 `mem_object_names`/`unknown_memory_names` 这类不对称命名）、默认值、
   null 归一、`min_length`、忽略多余字段；400/404/422/503(`Retry-After: 0`)；detail 为 `"[CODE] message"`。
2. **鉴权**：`Authorization: Bearer <key>` 精确前缀、常量时间比较、admin 回落 `API_KEY`、401 的 OpenAI 风格嵌套错误体；
   `/health`、`/version` 公开。
3. **算法与格式**：`blob_name = sha256(path + content)`（无分隔符，小写 hex，客户端会自行计算后调 find-missing）；
   checkpoint token `<id>:<version>`；`formatted_retrieval` 文本（`Path:`/`Lines:` 头、`{lineno:>6}\t{line}`，bench 靠 `Path:` 行评分）。
4. **环境变量**：名称、默认值、取值范围、布尔解析；读 CWD `.env` / `.env.local`；接受 SQLAlchemy 风格 `DB_URL`
   （剥 `+asyncpg`/`+aiosqlite`）；`MILVUS_ENDPOINT` 为本地路径时走嵌入式向量；启动硬校验
   `EMBED_DIMENSIONS == MILVUS_DENSE_DIM`、`CHUNK_RECURSIVE_OVERLAP < SIZE`。
5. **CLI**：`oce serve/init/version` 参数、默认值、输出文案、退出码；个人模式 env 分层顺序。
6. **`/admin/*`**：全部路由、201/204/404/409/422、clamp 规则、UTC 时间输出 `Z`、null 不省略（官方 admin 面板依赖）。
7. **L0 热改**：`OCE_BENCH_HOT_CONFIG=allow` 闸门、`HOT_*` 白名单、generation 单调、effective 的 JSON 类型、422 detail 字典。
8. **框架行为**：body 不限大小（axum 默认 2MB 必须放开）；404/405 返回 `{"detail": ...}`；422 保持 `detail[]` 列表结构。

**不保留**（无存量约束）：数据库 schema 与 alembic 版本互通、Redis 键布局、Milvus collection 内部字段、
切块边界与 `content_hash`、Python 字符串语义（`splitlines`/`isspace` 等）。

## 4. 技术选型

| 领域 | Python | Rust |
|---|---|---|
| HTTP | FastAPI + uvicorn | axum + tower-http（cors/trace/limit） |
| 运行时 | asyncio 单循环 | tokio 多线程；CPU 任务 `spawn_blocking`/rayon |
| 配置 | pydantic-settings | serde + dotenvy，自写按组前缀加载与范围校验（保持 env 名不变） |
| 关系库 | SQLAlchemy async（PG/SQLite） | sqlx（`postgres`、`sqlite`），仓储 trait 下双实现，**不用 AnyPool** |
| 迁移 | alembic | `sqlx::migrate!`（pg/sqlite 各一套，全新基线，SQLite 开外键） |
| 向量（服务） | pymilvus Async/ORM | Milvus REST v2（reqwest） |
| 向量（个人） | Milvus Lite | SQLite BLOB + 内存 SIMD 暴力检索 |
| 队列 | redis-py + Lua | redis-rs（tokio + ConnectionManager），`BLMOVE`，Lua 去重走 EVALSHA |
| 模型调用 | openai SDK + httpx | reqwest 单例 Client（连接复用）；指数退避重试（含 429 / Retry-After） |
| 热重载 | 引用计数 + retire/drain | `ArcSwap<RetrievalStack>`，在途请求持有旧 `Arc` 自然排空 |
| 切块 | tree-sitter 0.25.2 + language-pack（运行时联网下载 grammar）+ langchain | tree-sitter 最新版 + crates.io grammar crate（**编译期静态链接，离线可用**）；递归切分自实现 |
| 正则 | `re`（含 lookaround） | `regex`；少量 lookaround 手写替代 |
| 监控 | psutil + loguru | sysinfo + tracing/tracing-appender（按大小轮转用 file-rotate） |
| 用量记账 | ContextVar | 请求上下文显式传递 `Arc<Usage>`（不用 task_local，避免 spawn 边界丢失） |

## 5. 关键风险与对策

### 5.1 切块与行号
- 行切分统一按 `\n`（`\r\n` 去掉 `\r`），与 tree-sitter 的 row 定义一致。Python 版用 `str.splitlines()`，在 `\r`、`\x0c`、
  `\u2028` 处与 tree-sitter row 错位，属于 bug，不复刻。
- 字符预算（6000 / 300 / 700、上下文 32000、片段 1600 等）继续按字符数（`chars().count()`）计；AST 窗口尺寸
  继续按非空白字节计（cAST 论文口径）。两者是有意的不同单位，在类型上区分。
- 质量对照：移植 `tests/unit` 中切块相关用例的断言（精确边界类与不变量类都保留），外加不变量属性测试
  （块文本 = 对应行拼接、覆盖性、预算上限）。

### 5.2 grammar 来源
- 只用 crates.io 上依赖 `tree-sitter-language` 的 grammar crate（与 tree-sitter 版本解耦）。没有维护良好 crate 的语言
  （如 nim、clojure、perl、dockerfile 等）先走递归切分兜底，按需求再补。具体清单在 P2.2 定稿。
- grammar 编译进二进制，修掉 Python 版"离线即静默退化、JSP 构造直接崩"的问题；C# 直接走 AST 切块。

### 5.3 双方言 SQL 与 SQLite 并发
- `IN` 绑定：PG `= ANY($1)`，SQLite `json_each(?)`；多行插入按绑定参数上限分批。
- SQLite 用连接池需 `busy_timeout` + 写串行化（单写连接），否则 `SQLITE_BUSY`。

### 5.4 Python 版已知问题：默认直接修正
无存量约束，下列问题在 Rust 版直接修正，以评测分数不回退为准：
- checkpoint version 被忽略且 `apply_checkpoint` 无锁 → 版本条件更新（`WHERE version = ?`）。
- API rerank 先截到 10 条，使 LLM 重排 `max_candidates=50` 失效 → rerank 保留候选给 LLM 重排后再截断。
- 路径索引过滤未校验 blob_name、空 scope 变全库搜索 → 统一校验，空 scope 返回空。
- 配置代理时 LLM 请求 `verify=False` → 始终校验证书。
- 同一查询在路径分支被 embed 2–3 次 → 请求内 embedding 缓存；dense 与 exact 召回并发。
- 符号在 save / mark_ready / 重复上传时重复提取 → 只在切块后提取一次。
- `MONITORING_FLUSH_MAX_BUFFER` 语义与文档不符 → 按文档实现"超出立即 flush"。

`batch-upload` 带 checkpoint 时不返回新 token 属于对外接口（§3.1），保持不变。

## 6. 架构（Cargo workspace）

```
oce-rs/
  Cargo.toml                    # workspace
  crates/
    oce-domain/                 # 纯领域：Blob/Chain/Chunk、intent 规则、retrieval 管线、selector、formatter、source_filter
    oce-chunk/                  # 切块：cast(AST)、recursive、markdown/vue/jsp、symbol_extractor、path_document；grammar 注册表
    oce-store/                  # sqlx 仓储（pg/sqlite）、迁移、报表
    oce-vector/                 # VectorIndex trait：milvus REST / 嵌入式 SQLite 向量
    oce-providers/              # embedder/reranker/LLM/TypeSafe intent、凭据解析、限流、重试
    oce-queue/                  # Redis 队列 + 进程内实现
    oce-app/                    # 应用层：commands/queries、worker、reconfigure、container 装配
    oce-server/                 # axum 路由、DTO、鉴权、中间件、CLI（bin: oce）
  tests/contract/               # 黑盒 HTTP 契约测试（base_url 参数化，可同时跑 Python 与 Rust）
  tools/fake-model/             # 假 OpenAI 兼容服务（确定性 embedding/rerank/chat），测试零外部依赖
```

依赖方向沿用 Python 版：`domain <- (chunk, store, vector, providers, queue) <- app <- server`。
bench（`oce bench`）**保留为 Python 工具**，仅通过 HTTP 驱动 Rust 服务；`serve/reset` 改为拉起/清理外部进程。

## 7. 阶段与任务拆分

每个阶段都有独立可验证的产物；阶段之间以测试门禁衔接。估时按单人全职粗估。

### P0 基础设施（约 2 天）
- [x] P0.1 `oce-rs/` workspace 骨架、clippy 配置、`oce --version`。
- [x] P0.2 GitHub Actions `rust.yml`：fmt / clippy `-D warnings` / test / release 构建，产物打包为 tar 上传 artifact；
      `paths` 过滤只在 `oce-rs/**` 变更时触发。
- [x] P0.3 测试机（8 核）工作目录、Python 基线环境、两份评测语料（flask、cc-switch，钉 commit）。
- [x] P0.4 **Python 基线测量**：个人模式空载 RSS、索引两份语料的 RSS 峰值/耗时、检索 p50/p99（假嵌入服务）。

### P1 契约测试与测试替身（约 3 天）
- [x] P1.1 `tests/contract`：把 `tests/unit/api` 中可黑盒化的用例改写成 HTTP 契约测试（鉴权、5 个数据面端点、admin 凭据 CRUD、
      reports 参数、热改端点）；先对 Python 服务跑绿。
- [x] P1.2 `tools/fake-model`：假 OpenAI 兼容服务（embeddings 返回确定性向量、rerank、chat），供契约测试与基线测量使用。

### P2 纯计算核心（约 7 天）
- [x] P2.1 领域模型：Blob/Chain/Chunk、blob_name、checkpoint token、source_filter、lang 映射。
- [x] P2.2 `oce-chunk` grammar 注册表：选定 crates.io grammar crate 清单，编译期静态链接。
- [x] P2.3 cAST 切块（AST 窗口装箱、整块保留、小块合并、超长行截断）。
- [x] P2.4 递归切分（按语言分隔符优先级）。
- [x] P2.5 Markdown、Vue/Svelte、JSP 专用切块。
- [x] P2.6 symbol_extractor（可改用 tree-sitter 精确提取）、path_document_builder。
- [x] P2.7 intent（patterns/signals/rules/resolver/taxonomy）、query_classifier、query_planner、clause split；对拍
      `tests/data/intent-benchmark.jsonl` 与 `test_intent_*` 用例。
- [x] P2.8 selector、formatter、source priority、RRF 融合、exact 合并、promote。
- 门禁：移植的单测断言全绿；切块不变量属性测试全绿；intent 基准集判定一致率不低于 Python 版。

### P3 存储层（约 6 天）
- [x] P3.1 sqlx 双方言仓储：Blob/Chain/Chunk/Symbol/Credential/Metrics；批量插入分批；`= ANY` / `json_each`。
- [x] P3.2 迁移：pg/sqlite 两套全新 sqlx migrations。
- [x] P3.3 VectorIndex trait；Milvus REST v2 实现（chunks + paths 两个 collection）。
- [x] P3.4 嵌入式向量实现（SQLite BLOB + 内存 SIMD cosine top-k + blob_name 集合过滤），个人模式默认。
- [x] P3.5 Redis 队列 + 进程内队列；worker。

### P4 模型调用与应用层（约 7 天）
- [x] P4.1 embedder（分段 8000/400、组批 32/32000、并发 4、加权平均 + L2 归一、维度校验）、reranker、LLM chat（thinking/reasoning 注入）、
      TypeSafe intent；重试/超时/限流；共享 reqwest Client。
- [x] P4.2 model_credentials 解析（kind + active + 最小 priority，env 回落）、两阶段 reload、`ArcSwap` 热替换。
- [x] P4.3 应用层：ingest / embed_pending / checkpoint / scope / search / gc / requeue / queue_admin / reconfigure（HOT_* 白名单）。
- [x] P4.4 用量记账与监控旁路（有界 mpsc + 批量 INSERT；sampler；cleanup；报表 SQL 聚合）。

### P5 HTTP 服务与 CLI（约 5 天）
- [x] P5.1 axum 路由 + DTO（serde 默认值/null 归一/min_length）、鉴权、错误映射、CORS、指标中间件、body 不限大小。
- [x] P5.2 配置加载（env 组前缀、`.env`/`.env.local`、范围校验）、日志（stderr + 文件轮转）。
- [x] P5.3 CLI：`oce serve/init/version`（个人模式默认值注入、迁移、env 模板）。
- 门禁：`tests/contract` 对 Rust 服务全绿。

### P6 端到端验证与切换（约 4 天）
- [x] P6.1 bench 解耦：`oce bench` 去掉对服务端内部模块的 import，`serve` 改为拉起 Rust 二进制；`reset` 改为调用服务提供的清理能力。
- [x] P6.2 两份基准在 8 核测试机上 Python vs Rust 同配置对跑：分数（Top-1 / nDCG@10）**不低于 Python 基线**。
- [x] P6.3 性能对比报告：空载/索引峰值 RSS、索引耗时、并发检索 p50/p99（索引进行中）。
- [x] P6.4 Dockerfile（多阶段构建，distroless/slim）、release workflow（二进制 + 镜像）、README 更新。

**合计约 34 人日**（不含评审与返工缓冲；建议按 1.3 系数预留）。P2 与 P3 可并行。

## 8. 首轮实测结果（2026-12-07）

框架与大致功能由 agent team 按 crate 并行实现（第一波 8 个叶子 crate、第二波 app/server），
workspace 280 个测试全绿，clippy `-D warnings` 通过；HTTP 契约测试（126 例，Python 基准全绿）对 Rust 服务同样全绿
（117 + 热改 8 + 闸门 1；关闭 500 重试）。

两份评测在 8 核测试机上同配置对跑（`bench/profiles/local.toml`、意图外呼关闭、确定性模型替身 `oce-fake-model`；
脚本 `oce-rs/tools/baseline/run-baseline.sh`）：

| 基准 | 实现 | 空载 RSS | 峰值 RSS | 服务端 CPU | 总耗时（索引+100 题） | 检索 p50 / p95 | 得分 | 报错 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| flask（225 文件） | Python | 230 MB | 347 MB | 273 s | 215 s | 1309 / 3997 ms | 45.2% | 3 |
| flask | **Rust** | **16 MB** | **54 MB** | **1.9 s** | **8.8 s** | **4 / 51 ms** | **48.1%** | 0 |
| cc-switch（951 文件） | Python | 231 MB | 890 MB | 2366 s | 2351 s | 19509 / 24820 ms | 25.6% | 0 |
| cc-switch | **Rust** | **16 MB** | **159 MB** | **18.5 s** | **40 s** | **15 / 73 ms** | **28.2%** | 0 |

说明：模型替身是本机特征哈希，分数只用于两版横向对比，不代表真实嵌入模型的检索质量；
Python 的 3 个报错是 SQLite 单连接下并发提交失败（`cannot commit transaction - SQL statements in progress`）。

### 8.1 索引进行中的检索尾延迟（2026-12-07）

先索引 flask 作为工作集，再一边持续上传 cc-switch（1030 个非空文本文件，每批 20 个）一边用 8 路并发检索，
统计窗口内的检索延迟（脚本 `oce-rs/tools/baseline/run-concurrency.sh`，窗口上限 180 秒）：

| 实现 | 上传完成 | 检索吞吐 | p50 / p95 / p99 | 最大 | 错误 | 峰值 RSS |
|---|---:|---:|---:|---:|---:|---:|
| Python（监控关闭） | 60 / 1030（184 s） | 0.6 qps | 11291 / 18297 / 22119 ms | 23.5 s | 97×500 | 521 MB |
| Rust（读路径修复前） | 1030 / 1030（58 s） | 59 qps | 92 / 421 / 1000 ms | 2.8 s | 0 | 227 MB |
| **Rust** | **1030 / 1030（77 s）** | **124 qps** | **84 / 101 / 113 ms** | **0.2 s** | **0** | **230 MB** |

读路径修复：检索、`find-missing`、`blob-status` 的只读查询改走事务外连接（`ChunkLookup::blob_statuses` /
`chain_members`），不再用以 `BEGIN IMMEDIATE` 开启的工作单元与后台索引抢 SQLite 写锁。

压测中发现的 Python 版现存缺陷（Rust 版均不存在）：
- 空白文件切出 0 块后不置 ready，blob 永远 nonindexed，客户端等待索引会无限等待。
- SQLite StaticPool 单连接被所有会话共享：监控 sink 定时 flush 的提交会打断进行中的入库事务，出现
  `chunk ... content not found` 与 SQLAlchemy identity map 警告，部分 blob 永远停在未就绪（开启监控时压测预热 30 分钟未完成）。
- 并发检索与同步索引同处一个事件循环：索引期间检索 p50 超过 11 秒，并伴随大量 500。

已完成的后续事项与终测结果见 §9。
已完成：CI 产物验证、bench 解耦（`oce bench serve --server-bin`）、Docker/发布流程、PostgreSQL 16 + Redis 7 真机验证
（门控测试全过；服务模式契约测试除「个人模式队列关闭」预期差异外全过；参数对齐后 flask 得分与个人模式一致）。

## 9. 优化终测（2026-12-08）

功能完成后引入 codex 审阅（三路并行，23 条意见全部修复）；随后按 perf 剖析的热点做速度优化（向量检索、索引链路、
检索请求路径三组并行），并在真实模型下做检索质量优化。最终版 `rust/rewrite` workspace 352 个测试全绿，
CI 在 Linux / Windows / macOS 上通过，HTTP 契约测试 117 + 热改 8 全绿。

### 9.1 三方同条件对比（真实模型）

同一台 8 核测试机、同一套题（flask、cc-switch 各 100 题）、同一评分代码、同一模型：硅基流动
`Qwen/Qwen3-Embedding-0.6B` + `Qwen/Qwen3-Reranker-0.6B`。BCE（better-context-engine）关闭 LLM 路径，
它的检索总是带重排，与 OCE「开 rerank」一列对应。

| 指标 | 基准 | **Rust OCE（最终版）** | Python OCE | BCE |
|---|---|---:|---:|---:|
| 准确率（开 rerank） | flask | **86.4** | 79.2 | 68.4 |
| | cc-switch | **76.8** | 68.4 | 63.5（两次 64.3 / 62.7） |
| 准确率（关 rerank） | flask | **79.0** | 71.4 | — |
| | cc-switch | **70.1** | 61.1 | — |
| 索引耗时 | flask（225 文件） | **5.1 s** | 未单独测（含 100 题总耗时 225 s） | 16.2 s |
| | cc-switch（951 文件） | **52 s** | 未单独测（含 100 题总耗时 2573 s） | 626 s |
| 检索 p50（开 rerank，含在线模型往返） | flask | **618 ms** | 1544 ms | 约 800 ms |
| | cc-switch | **624 ms** | 19791 ms | 2600–3100 ms |
| 检索 p50（关 rerank） | flask / cc-switch | **77 / 76 ms** | 1390 / 20483 ms | — |
| 服务进程峰值内存 | flask / cc-switch | **40 / 49 MB** | 324 / 830 MB | 209 / 209–261 MB（另有 PostgreSQL） |
| 检索报错 | 合计 400 次 | **0** | 3 次 500 | 0 |

准确率为 score_pct（Top-1 与 nDCG@10 各占一半）。质量优化主要来自：Qwen3-Embedding 查询侧任务指令（关 rerank
约 +5.5）、Qwen3-Reranker 任务指令（开 rerank 约 +6～+9，在 4 种措辞中选两份基准均值最高者，含轻度调参成分）、
rerank 字符预算按候选均分（不再丢弃尾部候选）、全部被 min_score 过滤时回退融合顺序。BM25 词面通道已实现但未达
采纳标准（两份基准一升一降），默认关闭（`RETRIEVAL_LEXICAL_ENABLED`）。速度优化之后用最终版重测，四组得分与质量
优化分支相差都在 ±0.8 以内，量化等速度改动没有损失质量。消融明细见 `oce-rs/tools/realmodel/quality-experiments.md`。

perf2（int8 粗排门槛 20000 → 2048 行，cc-switch 规模也改走量化）之后再次复核：flask 关 / 开 rerank 79.02 / 86.27，
cc-switch 关 rerank 70.06，开 rerank 两次 75.88 / 77.66（均值 76.8）。关 rerank 的结果是确定性的，与量化前逐分一致，
说明 int8 粗排 + f32 精排在真实向量上没有改变召回；开 rerank 的 ±1 波动来自在线重排服务。

### 9.2 速度优化 A/B（Rust 优化前 `2ee51ee` vs 最终版）

`oce-perf`（进程内零延迟确定性 embedder，只测 Rust 自身开销）同一时段背靠背交替运行，3 次取中位数：

| 场景 | 优化前 | 最终版 | 提升 |
|---|---:|---:|---:|
| 索引 flask | 1.4 s | 0.7 s | 2.0× |
| 索引 cc-switch（1030 文件） | 24.2 s | 8.8 s | 2.75× |
| 索引 cc-switch ×20（2 万文件、16.5 万向量） | 645 s | 332 s | 1.9×（最终版运行时机器负载更高） |
| 检索 cc-switch 8 并发 qps（checkpoint / added） | 73 / 44 | 229 / 185 | 3.1× / 4.2× |
| 检索 ×20 单请求 p50（checkpoint / added） | 578 / 1119 ms | 31 / 69 ms | 18.8× / 16× |
| 检索 ×20 8 并发 qps（checkpoint / added） | 4.1 / 1.8 | 34.8 / 24.6 | 8.5× / 13.7× |
| 索引进行中的并发检索（8 路检索 + 上传 1030 文件） | 上传 77 s，124 qps | 上传 21.8 s，147 qps | 上传 3.5× |

主要手段：嵌入式向量库连续存储 + 位图 scope + 运行时分派 SIMD（`pulp`，无 unsafe）+ int8 粗排 f32 精排（top-30
召回 1.0）+ 多查询一次扫描 + 共享扫描线程池；索引写库批量化、切块与符号提取多核并行、嵌入与写入流水线；检索请求
路径缓存 checkpoint 成员、只查 pending、大工作集符号检索改写、查询向量 LRU。各项前后数字见
`oce-rs/crates/oce-perf/BASELINE.md`。

测试机上单并发 p95/p99 稳定在 60–80 ms 的尾延迟，来源已查清：**宿主机对每个 vCPU 做了 CPU 配额节流**。
单个 vCPU 持续满载 10 秒，guest 侧 `/proc/stat` 记到 user 30%、steal 70%；4 个 vCPU 同时满载时每核同样约 33%。
节流周期约 100 ms：一个与 OCE 无关的 C 程序在同一个核上反复顺序扫描 42 MB 数组，耗时严格按「9 ms、9 ms、80 ms」
循环（慢的占 31–34%，8 个核并行各跑一份比例相同）；纯寄存器计算循环同样出现周期性停顿；guest 内 cgroup 没有
任何配额（`cpu.max = max`，`nr_throttled = 0`）。vmstat 的 `st` 只有 3–9%，是因为分母包含了空闲时间。
因此：请求只要碰上配额用完就要多等 70–80 ms（这就是 p95/p99 的来源，与阶段无关），CPU 时间越长的请求越容易碰上；
这台「8 核」机器持续满载时实际算力约等于 2.4 个物理核。同一二进制在另一台无节流的机器上单并发 p99 5.3 ms、零慢请求。
本文所有吞吐量都是在这种节流下测的，绝对值偏保守；A/B 对比一律是同一时段交替运行，相对结论不受影响。

### 9.3 核数受限扩展性（2026-12-08，最终版 `oce-perf`）

用户指出「8 核机器上跑 8 路并发不具普适性」，于是用 `taskset`（亲和性 1/2/4/8 核）与 cgroup 配额（`CPUQuota=200% / 400%`，
不绑核）限制 oce-perf，在每种限制下依次完成索引和 1/2/4/8 路并发检索（脚本 `oce-rs/tools/baseline/run-scaling.sh`，
结果 `/data/oce-bench/results/scaling-8core/summary.md`）。进程内零延迟 embedder，只测 Rust 自身开销；检索为 checkpoint 方式。
线程池全部按可用核数自动缩放（扫描池 `oce-vscan`、切块池 `oce-chunk`、tokio worker 在 1/2/4/8 核下分别为 1/2/4/8 个；
cgroup 配额 200% / 400% 下为 2 / 4 个，因为 `available_parallelism` 会读取 cgroup v2 的 `cpu.max`）。

| 限制 | flask qps c1 / c8 | cc-switch p50 c1 | cc-switch qps c1 / c8 | ×5 p50 c1 | ×5 qps c1 / c8 | 索引 flask / cc-switch / ×5 |
|---|---:|---:|---:|---:|---:|---:|
| 1 核 | 127 / 127 | 5.5 ms | 52.5 / 54.6 | 83.5 ms | 18.4 / 18.6 | 1.22 / 19.7 / 109 s |
| 2 核 | 135 / 272 | 4.8 ms | 68.5 / 111 | 11.7 ms | 29.8 / 37.0 | 1.31 / 13.3 / 77.6 s |
| 4 核 | 148 / 447 | 4.7 ms | 79.1 / 188 | 9.6 ms | 41.1 / 66.3 | 0.65 / 11.7 / 64.9 s |
| 8 核 | 167 / 456 | 4.8 ms | 95.8 / 259 | 8.4 ms | 52.9 / 108 | 0.60 / 9.6 / 56.3 s |
| 配额 200% | 145 / 284 | 4.4 ms | 96.6 / 204 | 11.8 ms | 39.5 / 52.0 | 0.98 / 10.9 / 66.2 s |
| 配额 400% | 163 / 497 | 4.3 ms | 100 / 273 | 9.9 ms | 46.8 / 89.3 | 0.63 / 9.4 / 57.9 s |

语料：flask 226 文件 / 563 向量行；cc-switch 1030 文件 / 8252 行；×5 为 cc-switch 复制 5 份（5150 文件 / 41315 行）。

- **检索吞吐随核数近线性增长**：cc-switch 峰值 qps 1→2→4→8 核为 56→111→188→259（2.0×/3.3×/4.6×），×5 为 18.6→37→66→108
  （2.0×/3.6×/5.8×）。flask 太小（每请求约 2 ms 固定开销），4 核以上停在约 450–500 qps。
- **少核下加并发只是排队**：1 核时 c1 与 c8 的 qps 相同，c8 的 p50 约为 c1 的 8 倍；不会因为线程过多而变慢（没有过量线程争抢）。
- **单请求延迟基本不依赖核数**：flask / cc-switch 单并发 p50 在 1 核下也只有 2.3 / 5.5 ms。×5 在 1 核时 p50 83.5 ms，
  原因是单次扫描 4 万行的 CPU 时间约 10–20 ms，在前述节流下大概率跨过配额窗口，延迟分成约 10 ms 与约 80 ms 两档；
  用 2 线程扫描、单线程扫描、C 微基准对照，慢的比例只随单次 CPU 时间变化，与线程池无关。
- **cgroup 配额比同等数量的绑核更好**：200% 配额（不绑核、总量 2 核）cc-switch c8 204 qps，绑 2 核只有 111。
  推测与宿主机节流有关：guest 侧配额按任务实际运行时间计（不含 steal），不绑核时负载可以摊到 8 个 vCPU 上，
  各自使用宿主机给的约 30% 份额；绑 2 核时只有两颗被节流的 vCPU 可用。
- **索引**：1 核 cc-switch 19.7 s、×5 109 s；2 核分别快 1.5× / 1.4×，8 核 2.1× / 1.9×。剩余的串行部分是 SQLite 单写者
  （chunk 写入与向量写入），详见 BASELINE「核数受限与再优化」。

### 9.4 服务模式（真实 Milvus 3.0）与第二轮质量实验

- **真实 Milvus**：测试机用 podman 部署 `milvusdb/milvus:v3.0.0` 单机版，PostgreSQL + Redis + Milvus + 后台 worker 的服务模式
  跑完整真实模型评测。实测发现并修复了 5 个兼容问题（JSON 字段以字符串返回、默认 Bounded 一致性导致写后读不一致、
  `get_stats` 不含未 flush 段、growing segment 临时索引使 recall@30 只有 0.914、chunk_id 长度上限），大 scope 过滤改用
  `exprParams` 模板参数（2 万个名字一次查询约 0.5–0.7 s，消除拼接表达式的注入面）。修复后服务模式与个人模式得分一致：
  flask 79.03 / 86.27（嵌入式 79.01 / 86.36），cc-switch 70.31 / 76.89（嵌入式 70.04 / 76.95）。契约测试除「个人模式队列关闭」
  这一条预期差异外全部通过。细节见 `oce-rs/tools/milvus/README.md`。
- **嵌入文本加结构上下文**（类名/函数签名作用域链，`File: ...\nScope: class X > def f(...)`）：实现完成（含迁移
  `0003_blob_chunks_scope.sql`），但两份基准关 rerank 下降 0.8–1.4、cc-switch 开 rerank 下降 1.9–2.4（只给续块加也同样下降），
  不满足采纳标准，**默认关闭**（`CHUNK_SCOPE_ENABLED`）。原因：同一个类的所有方法共享 `class X` 前缀，拉近了同类块之间的相似度，
  而本基准的失败题主要是「实现文件与同名文件争排名」，不是缺上下文。
- **中文提问查英文代码**：查明原 LLM 改写此前没生效的原因是评测脚本里 `LLM_API_KEY` 写死为无效值（401 后静默回退），
  不是管线问题；原 `expand` 改写在 key 修好后反而明显变差（文件名猜测污染召回）。新增 `translate` 模式：只对含非 ASCII
  的问题调用一次 LLM 译成英文句，作为第二路向量查询并附在重排查询后。四组得分都没有下降（+1.7 / +0.2 / +1.8 / +1.0），
  代价是每个中文请求 p50 +0.5 s、p95 +2–4 s，收益接近单次评测噪声，因此**作为可选开关提供，默认关闭**
  （`RETRIEVAL_QUERY_REWRITE_ENABLED=true` + `RETRIEVAL_QUERY_REWRITE_MODE=translate`）。另一个发现：`cross_language` 类题目
  其实是「需要同时命中前端 + 后端等多种语言文件」的覆盖问题，与翻译无关。细节见 `quality-experiments.md` 第五节。

### 9.5 大仓库实测：openidea（2026-12-08，合并到 master 后）

语料 `l0ng-ai/openidea`（commit `ab79e18`，Rust + TypeScript 的 IDE，9103 个跟踪文件）。按服务端准入规则上传
**7432 个文件 / 82.4 MB 文本**，切出 **45,246 个 chunk**（另有 7,385 条路径向量、21 万条符号），约为 cc-switch 的 8 倍。
二进制为 master（`672a237`）加 429 修复（见下）。检索题是 30 道中文抽查题（`oce-rs/tools/realmodel/datasets/`，
每题只标一个主文件，不是正式基准）。

**真实模型，两家平台同一模型、同一 OCE 配置**（嵌入 `Qwen3-Embedding-0.6B`、重排 `Qwen3-Reranker-0.6B`，嵌入并发 4、每批 16）：

| 指标 | 硅基流动 | moark（模力方舟） |
|---|---:|---:|
| 建索引耗时（7432 文件，2207 万 token） | 1052 s | **627 s**（并发 8、每批 32：597 s） |
| 其中服务进程 CPU | 114 s | 128 s |
| 限流（429）等待次数 | 1476 | **0** |
| 检索 p50 / p95（关 rerank，含一次在线查询嵌入） | **93 / 206 ms** | 297 / 504 ms |
| 检索 p50 / p95（开 rerank） | **624 / 859 ms** | 771 / 1058 ms |
| 抽查题 Top-1（关 / 开 rerank） | 9 / 14 | 10 / 15 |
| 建索引时峰值 RSS | 800 MB | 813 MB |
| 重启加载耗时 / 加载后 RSS / 检索时峰值 | 7.3 s / 454 MB / 489 MB | 7.9 s / 454 MB / 490 MB |
| 数据目录 | 633 MB | 633 MB |

- **建索引的瓶颈在模型服务，不在 OCE**：服务进程只用了约 2 分钟 CPU，其余时间都在等嵌入接口。用本地假模型（无网络、无限流）
  同样 7432 个文件只要 **130–146 s**（CPU 110–129 s）。硅基流动的吞吐被 TPM 限额卡在约 126 万 token/分钟；moark 没有触发限流，
  瓶颈是评测客户端逐批串行上传 + 个人模式同步嵌入（每批约 2.7 s，加大并发只快 5%），客户端并行上传或服务模式后台 worker 还能更快。
- **抽查题**：开 rerank 时 Top-1 / Top-3 / Top-5 = 14 / 23 / 26（硅基流动）。没排第一的多半是另一个说得通的文件
  （前端 `askpass.ts` 对后端 `askpass.rs`、另一目录下的同名 `ru.json` 等），真正没找到的 4 题。
- **限核（oce-perf 零延迟嵌入，44,331 chunk，checkpoint 检索）**：

  | 核数 | 建索引 | 单请求 p50 | 8 并发 qps |
  |---|---:|---:|---:|
  | 1 | 203 s | 88 ms | 14.3 |
  | 2 | 156 s | 22 ms | 28.3 |
  | 4 | 131 s | 16 ms | 49.9 |
  | 8 | 127 s | 12 ms | 74.6 |

  4 核以上建索引不再变快（SQLite 单写者串行）。客户端每次用 `added_blobs` 声明整仓（约 9000 个名字）比用 checkpoint 多
  7–15 ms，建议客户端用 checkpoint。
- **内存**：稳定状态约 450–490 MB，主要是 5.3 万行向量常驻（f32 4 KB + int8 1 KB / 行，约 270 MB）加 chunk 正文。刚建完索引时
  RSS 约 800 MB 且不回落：glibc 把建索引过程中已经释放的约 230 MB 留在各线程 arena 里，`malloc_trim(0)`（用 gdb 手动调用验证）
  可降到约 600 MB，重启即回到 453 MB。试过但不采纳：mimalloc（峰值 +20%、稳定状态 +100 MB）、`MALLOC_ARENA_MAX=2`
  （峰值 641 MB 但建索引 CPU 翻倍）、固定 `MALLOC_MMAP_THRESHOLD_`（无效）。最终采用 `malloc_trim`：新增 `oce-alloc` crate
  （工作区唯一允许 unsafe 的地方，只有这一处 FFI，仅 Linux glibc 生效，其它平台空操作），建索引每批结束时打标记，后台任务每
  `OCE_MALLOC_TRIM_INTERVAL_SECS`（默认 10 秒）检查一次、有标记才在阻塞线程池里调用 `malloc_trim(0)`。同时段交替 A/B（各 2 次）：
  建完索引 15 秒后 RSS 819–826 → **586–593 MB**（−235 MB），建索引峰值 814–822 → 734–749 MB，建索引耗时与 CPU 相差 +1% / +5%
  （噪声范围内），重启后与检索阶段不变。

**建索引遇到限流直接失败（已修复）**：首次用硅基流动跑 openidea 时，上传到约 1000 个文件就触发 TPM 上限；原重试策略对 429
只重试 2 次（0.5 s、1 s），个人模式同步嵌入让 `/batch-upload` 直接返回 500。修复后 `RetryPolicy` 给 429 单独的重试预算：
建索引路径（`embed_documents`）优先按 `Retry-After`，否则按 2、4、8、16、30… 秒退避，最多 8 次（约 2.5 分钟，跨过 60 秒 TPM 窗口）；
检索路径（`embed_query`）仍然快速失败，不让一次检索被限流拖住几分钟。

**三个平台的接口限制**（`oce-rs/tools/realmodel/probe-embed-limits.py`，输入为 openidea 源码片段，每条约 1500 字符）：

| | 单请求 128 条 / 单条 3.2 万字符 | 4 并发 | 8 并发 | 16 并发 |
|---|---|---|---|---|
| 硅基流动 Qwen3-Embedding-0.6B | 可以（0.9 s / 0.4 s） | 448 万 token/分，无 429 | 367 万/分，20% 请求 429 | 122 万/分，78% 请求 429 |
| moark Qwen3-Embedding-0.6B | 可以（2.6 s / 1.1 s） | 169 万/分 | 296 万/分 | 350 万/分，无 429 |
| moark jina-embeddings-v4 | 可以（11 s / 1.0 s） | 12 条/秒 | 12 条/秒 | — |
| NVIDIA `nvidia/nemotron-3.5-embed-1b` | 64 条超时（>120 s）/ 9 s；128 条被内容审查拒绝 | 约 1 万 token/分，p50 60 s | 约 2 万 token/分，53% 请求被审查拒绝 | — |

硅基流动表现为令牌桶：起初能冲到约 450 万 token/分，用完后稳定在约 120 万 token/分（`TPM limit reached`）。moark 两分多钟内
连续消耗约 560 万 token 未触发限流，吞吐只受服务端延迟限制；响应头里两家都没有限流信息。jina-embeddings-v4 忽略 `dimensions`，
固定返回 2048 维（OCE 需整体配置成 2048 维，向量内存翻倍），用量恒报 0 token，且吞吐只有约 12 条/秒（openidea 约需 70 分钟），
不建议用于建索引。moark 的重排接口与 OCE 的请求/响应格式完全兼容。

NVIDIA API Catalog（`https://integrate.api.nvidia.com/v1`，`nvidia/nemotron-3.5-embed-1b`）**不可用于建索引**：
它是非对称模型，不带 `input_type` 直接 400（OCE 已支持，见下）；即使串行、每批 4 条，延迟也在 1.4–41 s，偶有 300 s 超时，
每批 16 条 40–99 s，持续吞吐约 1–2 万 token/分钟（硅基流动的 1% 左右）；更关键的是带**内容安全审查**：同一批代码片段
被稳定拒绝（HTTP 422 `input rejected by content safety screening`），按 16 条一批约有 1/4 的批次被拒，整批失败。
支持 `dimensions` 降到 1024（默认 2048），响应头无限流信息。由于限制远多于硅基流动，未继续做准确度评测（cc-switch 建索引就要数小时，
且被拒的代码无法入库，分数不能代表模型本身）；如需评估该模型，应改用自部署 NIM（同一 API、无限流与审查）。

为接入这类非对称模型，嵌入器新增 `EMBED_QUERY_INPUT_TYPE` / `EMBED_DOCUMENT_INPUT_TYPE`：查询与建索引分别在请求里带
`input_type`；两者都未配置时，`nvidia/*embed*` 模型默认 `query` / `passage`，其它模型不发送（行为不变）。

### 9.6 第三轮优化 opt3（codex 审阅 1–8 项，2026-12-08）

按 [`rust-optimization-review.md`](rust-optimization-review.md) 的前 8 项，5 个子 agent 在独立 worktree 并行开发，主会话
cherry-pick 到集成分支 `rust/opt3`，统一做全量测试（403 个）、A/B、codex 审阅后合并：

| 项 | 改动 | 主要落点 |
|---|---|---|
| 1 | HTTP 成功路径按值消费 JSON `Value`，不再整份复制字符串（422 结构逐字节不变） | `oce-server/src/errors.rs` |
| 2 | scope 关闭时不再计算作用域链；开启时标题栈顺序维护 | `oce-chunk` |
| 3 | SQLite 写连接与向量库 `cache_size` 64 → 16 MiB；只读事务用默认小缓存 | `oce-store/src/conn.rs`、`oce-vector/src/embedded.rs` |
| 4 | `pending_among` 负条件查询加部分索引 `ix_blobs_not_done`（迁移 0004，SQLite/PG） | `oce-db` |
| 5 | 索引纯读取改 `begin_read()` 只读事务（SQLite 延迟 BEGIN、PG READ ONLY 快照）；同步上传只处理 pending | `oce-core`、`oce-store`、`oce-app` |
| 6 | provider 实例上信号量统一限制文档嵌入在途 HTTP（= `EMBED_MAX_CONCURRENCY`，退避期间仍持有），查询不占；服务模式 worker 有界微批 + Redis 连接复用 | `oce-providers`、`oce-app/src/worker.rs`、`oce-queue` |
| 7 | 嵌入/Milvus 请求响应去 JSON DOM（f32 位模式、请求字节与旧实现一致），`usage` 宽松解析 | `oce-providers`、`oce-vector/src/milvus.rs` |
| 8 | 并发 chunk 检索同 scope/top_k/阈值的请求合并成一次扫描（leader/follower，无等待窗口，结果逐位相同） | `oce-vector/src/scan_queue.rs` |

**结果不变**：确定性本地假模型下，基线 `8ae71ef`、opt3 去掉第 8 项、opt3 最终版三者在 flask/cc-switch 共 200 题上逐题返回路径
与得分完全相同；服务模式（假模型）得分也逐位相同。真实模型下关 rerank 得分有极小浮动（flask 79.0166 → 79.0222、
cc-switch 70.0554 → 70.2482），原因是**硅基流动对同一文本在不同批/批内位置返回的向量逐位不同（余弦约 0.99994）**，
而第 5 项改变了同步建索引的分批边界；服务模式真实模型得分与基线逐位一致（70.05543）。

**检索吞吐**（oce-perf，交替各 3 次中位数，checkpoint/added 两种工作集）：2 核 c8 openidea 26.0 → 37.3 qps（added，+43%）、
35.0 → 43.8（checkpoint，+25%），p99 597 → 380 / 477 → 279 ms；2 核 c8 cc-switch +17–18%；8 核 c8 openidea added
73.8 → 99.2（+34%），checkpoint 与 cc-switch 持平；单并发持平。建索引 2–8% 波动内略快。

**内存**（openidea，真实服务 + 本地假模型，交替各 2 次）：重启后 453 → 405 MB，检索后 482–487 → 432–434 MB，
建完索引 604–618 → 542–544 MB，建索引峰值 737–791 → 700–705 MB，建索引耗时不变。

**服务模式**（PG + Redis + Milvus，cc-switch，假模型，交替各 2 次）：上传 + worker 建完索引 63.6 / 42.2 → 34.7 / 24.7 s（约 1.8×）。

**硅基流动建 openidea 索引**：429 等待 1476 → 972 次（重试序号 0/1/2/3 = 964/465/44/3 → 920/47/5/0），建索引 1052 → 1066 s
（受服务端 TPM 约 125 万 token/分 限制），峰值 RSS 800 → 583 MB。首次 429 几乎没减少：统一的是在途请求数而不是 token 速率，
见第二轮审阅 [`rust-optimization-review-2.md`](rust-optimization-review-2.md) 的 R1–R6。

**codex 审阅**：对 opt3 全部改动提出 1 条 P2（类型化解析把可选 `usage` 设为结构体，兼容端点返回 `[]`/`false` 时整个响应失败），
已改为宽松解析并补回归测试，复审无新问题。集成中另修 1 个测试竞态（scan_queue 结果送达与 leader 归还席位之间的窗口）。

### 9.7 第四轮优化 opt4（codex 第二轮审阅，2026-12-09）

依据 [`rust-optimization-review-2.md`](rust-optimization-review-2.md)，用户批准范围：速度/内存 S1–S6、S8、S10，f16 精排（默认开启）、
chunk 正文不常驻（默认开启），以及 429 方向 R1–R4、R6。4 个子 agent 在独立 worktree 并行开发，主会话集成到 `rust/opt4`：

| 项 | 改动 | 默认 / 开关 |
|---|---|---|
| f16 精排（S11） | 内存精排副本改存 f16（chunk 与路径表），int8 粗排仍由原始 f32 量化；SQLite 仍存 f32，无迁移 | 开；`OCE_VECTOR_F16=off` 回到 f32 |
| 正文不常驻（S10） | 内存不存 chunk 正文；每个召回分支 top-k 之后在扫描线程内用 rusqlite 只读连接按 chunk_id 批量回读，校验 content_hash，不一致时释放锁让出后重扫（≤2 次），仍不一致丢弃 | 开；`OCE_VECTOR_CONTENT_RESIDENT=on` 回到常驻 |
| 启动加载（S6） | `spawn_blocking` 内用 rusqlite 只读连接直接装表（与 sqlx 共用同一份 `libsqlite3-sys`） | — |
| 向量库 WAL | 加载完成、写入静默 1.5 s、关闭时 `wal_checkpoint(TRUNCATE)`，`journal_size_limit` 64 MB | — |
| 动态 SQL 语句缓存（S1） | 多行 INSERT `.persistent(false)` 不进连接级语句缓存 | — |
| worker 预算读取（S2） | `begin_read()` + 只查 `content_size`（新增 `BlobRepository::content_sizes`，带默认实现）；仅服务模式/启用 worker 时生效 | — |
| 文本生命周期（S3） | 上传正文 ingest 后立即释放、嵌入文本按在途窗口懒生成、`LocatedChunk` 所有权移动、provider 短输入借用 | — |
| 无序完成（S5） | 嵌入批 `buffer_unordered` + 批号携带各自 chunk，有界；全部写完才置 ready | — |
| 查询 single-flight（S8） | 同一缓存 key 的并发冷查询共享一次模型调用；leader 取得身份后复查 LRU | — |
| 嵌入 TPM 准入（R1–R4、R6） | provider 共享令牌桶（每次真实 HTTP 尝试前准入，含重试）、usage 校准、429 共享冷却与换代统一重排、错误体 1 s 有界回收 + 抖动（仅文档路径）、乐观启动 | 关；`EMBED_TPM_LIMIT`、`EMBED_TPM_BURST_TOKENS`、`EMBED_TPM_OPTIMISTIC_START` |
| SQLite 专用写连接（S4） | 原型实测内存反而 +8–15 MB（各连接只缓存写过的页，并未各自涨满 16 MiB），**未采纳** | — |

**结果不变**：确定性本地假模型、flask/cc-switch 共 200 题，`OCE_VECTOR_F16=off` 时与基线（opt3）逐题返回路径与得分完全相同——
即 f16 以外的全部改动不改变结果；默认（f16 开）时 3 题次要位置换序（特征哈希向量近同分多），得分逐位相同。
真实模型：f16 开启后关 rerank flask 79.0166 → 79.0082、cc-switch 70.0554 → 70.0554（与之前离线模拟一致：分数误差平均约 7e-6）。

**内存**（openidea，真实服务 + 本地假模型，`fake-index-memory.sh`）：

| 时点 | opt3 | opt4 |
|---|---:|---:|
| 重启后 | 404–405 MB | **195 MB**（−52%） |
| 检索后 | 434–437 MB | **230–245 MB** |
| 建完索引 15 s 后 | 547–570 MB | **303–313 MB** |
| 建索引峰值 | 691–757 MB | **477–499 MB** |
| 启动加载 | 5.1–6.8 s | **3.1–3.2 s** |
| 数据目录 | 632 MB | 633 MB（WAL 修复后） |

建索引耗时不变（94–113 s 两版交替各轮在噪声内）；cc-switch 建完索引后另因 S1 少约 30 MB。

**检索速度**（oce-perf，零延迟进程内嵌入，只测引擎开销）：开关对照显示 f16 本身开销在噪声内，**正文不常驻每次检索多一次
主键回读**。openidea（4.4 万 chunk，扫描为主）单并发与 8 并发基本持平（8 核 c8 checkpoint 约 −8%）；cc-switch（8 千 chunk，
单请求只要 4–5 ms）8 并发 −3% 到 −13%，8 核单并发 p50 约 +0.6–1.3 ms（qps 约 −20%）。回读最初走 sqlx 异步池时代价更大
（单并发 −20–25%、8 并发 −15–20%），改为扫描线程内同步回读后降到上述水平。真实请求里嵌入查询本身 70–90 ms、开 rerank 600 ms 以上，
这 1 ms 约占 1%；如需引擎极限吞吐可设 `OCE_VECTOR_CONTENT_RESIDENT=on`（多占约 100 MB）。

**硅基流动建 openidea 索引的 429**（2207 万 token，每轮前空闲 5 分钟让服务端额度恢复）：

| 配置 | 429 等待 | 建索引耗时 | 峰值 RSS |
|---|---:|---:|---:|
| opt3（无 TPM 准入） | 972 | 1066 s | 583 MB |
| `EMBED_TPM_LIMIT=1200000` + 乐观启动 | 391 | 1063 s | 370 MB |
| `EMBED_TPM_LIMIT=1200000` + `EMBED_TPM_BURST_TOKENS=2000000` | **200**（−79%，相对最初 1476 −86%） | **1064 s** | 376 MB |

耗时仍由服务端 TPM 决定（约 125 万 token/分），准入只减少被拒请求；推荐硅基流动使用最后一行配置。

**服务模式**（PG + Redis + Milvus，cc-switch，假模型，交替各 2 次）：建索引 24.4/25.6 s 对 25.5/25.1 s，得分逐位相同。

**codex 审阅**：第一次审全部改动提出 3 条（429 换代时等待者聚集突发、错误体回收无独立超时、single-flight 未复查缓存），
修复后复审通过；正文回读改同步后又提出 1 条（单 worker 运行时内联重扫不让出、写入任务饿死导致丢命中），修复后复审通过。
集成中另发现并修复：正文回读开销超预期（改同步回读）、新增只读连接使向量库 WAL 不再顺带检查点（数据目录 +150 MB，已修）。

### 9.8 第五轮优化 opt5（大仓库建索引与整仓 added_blobs，2026-12-09）

先评估再动手：openidea（8984 文件）`oce-perf index` 8 核串行上传 87 s，其中元数据库写入 45.6 s（提交 30.4 s、符号关联 13.3 s）；
上传并发 4 为 59 s、并发 8 不再变快（等写锁累计 94 s）。整仓 `added_blobs` 的 HTTP 实测：服务端只比 checkpoint 多约 4–5 ms
（检索逻辑 2–3 ms + 494 KB 请求体解析约 2.5 ms），起初测到的「多 50 ms」主要是 Python 测试客户端用 httpx `json=` 编码大请求体的开销。
3 个子 agent 并行，原型须达标才合入：

| 项 | 改动 | 结果 |
|---|---|---|
| 评测客户端 | `oce bench run/sweep` 新增 `--upload-concurrency`（默认 4）与 `--workset {checkpoint,added}`（默认 checkpoint），参数写入运行记录；`--upload-concurrency 1 --workset added` 复现旧口径 | cc-switch 建索引 + 100 题 15.5 → 10.4 s，得分逐位相同 |
| WAL 检查点移出提交路径 | 元数据库写连接 `wal_autocheckpoint` 10000 → 50000 页（兜底），每 8 次写提交在另一条连接上后台 `wal_checkpoint(PASSIVE)`；`synchronous`/持久性不变 | openidea 串行上传 84.6 → 69.3 s（−19%，提交 30 → 12 s）、并发 4 61 → 56 s（−6%）、cc-switch −13%；数据目录不变 |
| 整仓名单缓存 | 缓存最近 4 份名单的排序去重结果，以及向量表「名单 → blob id」解析（每表 4 份，按 blob 数版本失效）；命中逐项比对原名单；只缓存每个名字 ≤ 64 字节的名单 | 服务端检索逻辑 added 11.5 → 7.0 ms、checkpoint 9.0 → 7.0 ms，两者差值归零；端到端 added 16.8 → 12.3 ms |

未达标或放弃：并发上传下的写入（单写者的符号关联与等锁仍是上限，−6%）、符号行按键排序写入、`cache_size` 128 MB（均无稳定收益）、
符号拆独立库文件与 `WITHOUT ROWID`（数据模型风险）。

**结果不变**：确定性假模型、flask/cc-switch 共 200 题，基线 / 新服务端 / 新服务端 + 新评测客户端（checkpoint 模式）逐题返回路径与得分完全相同。
内存（openidea）重启后 195 MB、检索后 245 MB 与 opt4 相同。

**codex 审阅**：全部改动提出 3 条（名单缓存只按条数不按字节、并发上传尾批失败不能及时取消、WAL 测试的观察语句自己做了检查点），
修复后复审又提出 1 条（取消测试依赖 `os.walk` 目录项顺序），均已修复。集成中另修：PG 门控测试共用 blob 1 互相踩数据（既有问题）；
测试机磁盘被并行 agent 写满致 PostgreSQL PANIC（已恢复，`oce-agent-cargo.sh` 提高余量门槛）。

### 9.9 后续可做

- 候选选择优化与合并批查询数上限（S7）、历史 blob 元数据回收（S9）、完整 AIMD（R3 后半）、16/32/64 批大小实验（R5）。
- 并发上传下的建索引上限是元数据库单写者（符号关联 + 提交）：进一步要动数据模型（符号表结构、拆库），需单独评估。
- 新切出的 chunk 直接携带到嵌入阶段免回读（风险高于收益，未做）。
- `cross_language` 覆盖：按语言/目录做多样化选择，或拆成多个子问题。
- 在无宿主机节流的机器上补跑一遍扩展性矩阵，得到不受 steal 影响的绝对值。
- 硅基流动、moark、NVIDIA 的 API key 都曾在对话中明文出现，评测结束后建议在各自控制台轮换。

### 9.10 Rust 客户端（oce-client / oce-client-mcp，2026-12-09）

把 Python 客户端 [opencontextengine-client](https://github.com/oce-ai/oce-client)（参考 commit 508dfe3）改写为 `oce-rs/crates/oce-client`：
单二进制（release：`oce-client` 6.5 MB、`oce-client-mcp` 8.6 MB），不依赖 Python。流程同服务端：两个 agent 并行改写（core / mcp，
先由主会话定接口骨架）→ codex 审阅 6 条（P1×2、P2×4，其中 5 条 Python 版同样存在）全部修复 → codex 只读给出 9 项速度/内存机会
（`docs/rust-client-optimization-review.md`）→ 三个 agent 按文件分组并行实施 → 集成 A/B → codex 第二轮审阅。

**兼容性**（硬要求，均有测试）：命令/参数/环境变量、`--json` 输出、状态库表结构与位置（两版交替读写同一个
`.oce-client/state.sqlite3`，`status --json` 逐字一致、切换后不重复上传）、blob 命名（与 Python 及服务端 `compute_blob_name` 一致）、
忽略规则（与 Python 判定差分：样例树 516 条 + 随机 3840 条 + 扩展夹具 1286 条全部一致）、MCP 工具定义与返回结构（以 Python 版 stdio 实际输出为黄金样本）、
HTTP 请求体（优化前后逐字节一致）。

**修正的 Python 版缺陷**：服务端数据被重置/checkpoint 被回收后整体补传重建（Python 只新建空链，检索缺内容）；无变化同步与检索也校验 checkpoint；
`remove` 后 `sync` 不被磁盘扫描覆盖；FIFO 等非普通文件不再让扫描永久阻塞；状态库在工作区内不再触发监听自循环；上传后等待就绪改为退避轮询
（Python 只等 5 秒，服务模式下大仓库会误判失败）；HTTP 超时默认 300 s（Python 固定 60 s，个人模式服务端在 batch-upload 内同步嵌入）。

**与 Python 版对照**（测试机，Rust oce + 确定性假模型，同一服务、检索结果 5/5 逐字一致）：

| 仓库 | 指标 | Python 客户端 | Rust 客户端 |
|---|---|---:|---:|
| openidea（8960 文件） | MCP 首次就绪 | 85–101 s | **55 s** |
| | MCP 静置 RSS | 86–89 MB | **19 MB** |
| | 单次检索（含服务端） | 278–497 ms | **10–62 ms** |
| | CLI 首次 sync（同一时段实测，优化前版本、并发 1） | 127 s / 96 MB / CPU 22 s | **104–111 s / 37 MB / CPU 4.9 s** |
| flask（230 文件） | MCP 首次就绪 / 静置 RSS | 3.6 s / 64.8 MB | **0.8 s / 11.5 MB** |

**优化轮 A/B**（openidea，改前 = 修复后的 ec45335，改后 = 集成版，同机交替 2 轮，范围为两轮结果）：

| 项目 | 改前 | 改后 |
|---|---:|---:|
| 首次 sync 耗时（服务端为主） | 55.8–57.9 s | 55.5–58.9 s |
| 首次 sync 峰值 RSS | 44–45 MB | **26–28 MB** |
| 无变化 sync | 0.92–1.04 s / 26 MB | **0.58–0.72 s / 14 MB** |
| 单文件增量 sync | 1.11–1.35 s / 26 MB | **0.69–0.75 s / 15 MB** |
| CLI retrieve（已同步） | 0.07–0.19 s | **0.01–0.11 s** |
| MCP 建完索引后 RSS（RssAnon） | 35–37 MB（27–28） | **18 MB（9.6）** |
| MCP 静置线程数 | 13 | **5** |
| MCP 连续 20 次检索后 RSS | 47–55 MB | **19 MB** |
| MCP 150 个并发工具调用峰值（copt-mcp 实测） | 线程 165 / RSS 460 MB | 线程 12–13 / RSS 33 MB |

主要改动：有效 checkpoint 的检索不读文件表、增量对账按路径/前缀范围读取、全量对账用紧凑行与位图（不克隆扫描结果）、
`commit_sync` 只更新变化的行、SQLite 页缓存 512 KiB；上传先序列化再释放原文、小请求借用式 DTO；规则层按目录建作用域索引（只查祖先层）、
DFA 缓存 128 KiB、先判忽略再 stat（openidea 全量 statx 27274→18216）；MCP 改 `current_thread` 运行时、并发调用按工作区排队、
监听事件与待处理路径有界（溢出改全量重扫）；每次同步后 `malloc_trim`；进程启动时 `mallopt(M_ARENA_MAX, 2)`（`oce-alloc::limit_arenas`，
用户设置了 `MALLOC_ARENA_MAX` 时以用户为准；服务端实测无收益，不使用）。默认上传并发定为 2：openidea 实测并发 1/2/4 = 62.0/56.3/51.8 s、
峰值 36/47/60 MB（另一次 69.7/62.1/62.2 s），2 与 4 的耗时差在噪声范围内而内存少 13 MB。

未做：indexer 与 context 共享同一份规则匹配器（收益不确定、需跨模块改动）；名单请求并发（本机无收益）；JSON 流式编码。
复现：`oce-rs/tools/client/e2e-compare.sh`（与 Python 对照）、`bench-ab.sh`（改前/改后 A/B）。

**零配置按需索引（2026-12-11）**：MCPHub 等代理托管时拿不到项目启动目录，此前要配 `--workspace-root` 或
`--allow-any-workspace`（后者还要求目录里直接有 `.git`/`pom.xml` 等项目标志）。按用户要求改成傻瓜式、少限制：没有配置固定工作区
（`--workspace`、`OCE_WORKSPACE(S)`）时不再回退到当前目录，以零个固定工作区启动，`workspace_folder` 必填，传入的任意已存在目录都按需索引
（状态库位置、`--max-workspaces` 上限与空闲淘汰沿用原按需索引）；底线只拒绝文件系统根、用户主目录及其上一级目录，省略 `workspace_folder`
时明确报错而不是悄悄用当前目录。项目标志检查删除；`--allow-any-workspace` 只为兼容旧配置保留（接受但不起作用）；`--workspace-root`
降为可选的范围限制。配了固定工作区时与 Python 版相同，仍只服务这些目录（不对其它目录按需索引，避免模型传子目录时重复建索引）。
同时，`oce-client`/`oce-client-mcp`/`oce` 的 `--version` 带上构建时的提交号（`0.3.1 (commit 1a2b3c4d5e6f)`），服务端 `/version`
增加 `commit` 字段：`build.rs` 按 `OCE_GIT_COMMIT` → `GITHUB_SHA` → `git rev-parse HEAD` → `unknown` 取前 12 位，
docker 构建经 build-arg 传入，便于确认测试机与用户手里的二进制是哪一版。

### 9.11 标识符出现位置召回（grep 式）与多目标保底（2026-12-10）

**问题**（用户 commonengine，Java，3386 文件）：「SM4 和 BCrypt 加密实现」漏 `JmsfBCryptServiceImpl`，「@CestcIgnore 怎么放行」漏
`GlobalConfigure`，grep 式的 fast-context 能找全。原因：① 查询侧 `extract_symbols` 不把 `BCrypt`/`CestcIgnore` 这类驼峰词、`@注解`、`SM4`
识别为标识符；② `symbol_occurrences` 只有 Rust/Python/TS/JS 的定义、无引用（全库只有 117 行）；③ scope 超过 `exact_max_scope_blobs=2000` 时精确召回整个跳过；
④ 最终约 10 个 chunk、每文件 ≤2 个，rerank 用完整问题比对，SM4 的多个文件占满名额，BCrypt 被挤掉；只有一行 `CestcIgnore.class` 的 GlobalConfigure 语义上不像「放行」。

**方案**：新增「标识符出现位置」通道（`oce-intent::extract_ident_terms` + `oce-store::ident`），只在查询含代码线索时运行：
- 识别 `@X`、驼峰/大小写混排（`BCrypt`）、字母数字混写（`SM4`）、snake_case、限定名、反引号；中文问句里的单个首字母大写库名（Feign、Camunda）为弱线索（降权、不保底）；无线索时结果逐位不变。
- 派生的按位切片 trigram 签名表（`ident_sig_*`，与 chunk 正文同库），查询时签名初筛 → 按 scope 过滤 → 读正文做大小写不敏感子串校验，含引用，不需要重建索引，**不受 2000 文件上限**；没有「静默退回 LIKE 扫描」。
- 生命周期：服务就绪前同步构建；每次触发查询前比对水位与覆盖行数，增量补齐（能发现 PostgreSQL 迟到提交）；同步周期由数据库租约锁跨进程串行化；未就绪时在结果最前加固定提示并记审计。
- 排序：定义/处理用法（`@interface X`、`X.class`、`getAnnotation` 等）与文件名含标识符优先，按选择性（类似 IDF）降权常见词。
- **最终选择保底**：保底候选取自通道自己的排序（不依赖 rerank 幸存者），每个标识符按「文件名含标识符 > 定义/处理用法 > 通道得分」选，已入选的跳过；注解若总命中多但处理用法 ≤10 个文件，保证前 min(3, 处理文件数) 个都在结果里；只贴注解的文件永不保底；保底总数 ≤ `final_select_k` 一半。
- `RERANK_MIN_KEEP`（默认 0 = 关闭；设为 N 则 rerank 幸存者不足 N 个时用融合顺序补足。实测默认 5 会让无代码线索的问题结果变多（「锁定账号」1→5 段），故改默认 0，保留配置项）。
- 新配置：`RETRIEVAL_IDENT_ENABLED`（默认 true）、`RETRIEVAL_IDENT_WEIGHT`、`RETRIEVAL_IDENT_TOP_K`、`RETRIEVAL_IDENT_MAX_PER_PATH`、
  `RETRIEVAL_IDENT_TIMEOUT_SECONDS`、`RETRIEVAL_IDENT_READY_WAIT_SECONDS`、`RERANK_MIN_KEEP`。另补 Java/Kotlin/Go/C# 的符号定义模式（只影响新建索引）。

**结果确定性与注解噪声（2026-12-10 补）**：① 同一问题两次调用结果不同，根源是硅基流动 rerank 分数每次有细微波动（旧二进制同样存在）：
`RERANK_SCORE_PRECISION`（默认 3）取整后再排序、比较 `min_score`；rerank 输出同分时用全序「分数降序 → 路径 → 起始行 → 内容哈希 → blob 名」（融合、合并、词面等其余环节同分本来就按首次出现顺序稳定排序，不动）。无代码线索的问题，片段内容与修复前一致；但取整后分数相同的片段改为按路径、行号排序，顺序可能与修复前不同（用户实测「数据字典缓存」「短信渠道」两题出现过顺序对调）；`OpenAIReranker` 内加进程内 LRU 缓存
（`RERANK_CACHE_SIZE` 512、`RERANK_CACHE_TTL_SECONDS` 600，0 关闭；键 = 查询、模型、指令、按序候选哈希；请求失败的降级结果不缓存；
凭据重载换委托时缓存随之清空）。② 注解类标识符：scope 里存在定义/处理用法 chunk 时，只贴 `@X` 的 chunk 不再进入通道输出（此前只排除在保底之外，
会在 @CestcIgnore 题里把只贴注解的 Controller 带进融合、挤掉 LoginPluginController）；没有任何处理用法时不过滤。③ 无代码线索的问题通道不运行，
由管线测试固定「通道开/关逐位一致」。

**C# 特性与 TS 装饰器（2026-12-10 补）**：注解的数据驱动判定（scope 里有定义就按注解处理，问句写不写 `@` 都一样）原来只认 Java
`@interface X` 与 Kotlin `annotation class X`，现在补上 C# 与 TS：
- **定义**：C# `class XAttribute : Attribute`（基类列表**第一个**类型以 `Attribute` 结尾、不是接口；排除
  `ProductAttribute : BaseEntity<ProductAttribute>`、`: IAttribute`、Kotlin `: Attribute()`、Python `class X(Base):`）。
  TS/JS `function X` / `const|let|var X` 的**当前声明符**里有装饰器特征（`SetMetadata(`、`createParamDecorator(`、`applyDecorators(`、
  `Reflector.createDecorator`、`Reflect.defineMetadata`、`…Decorator`/`…DecoratorContext` 类型、`descriptor: PropertyDescriptor`）。
  按整块词法标记（跳过字符串、注释、模板字符串、C# 原始/逐字字符串）判断声明是不是代码，按括号深度找声明符结束（区分泛型 `<T, U>` 与比较）。
- **贴用证据**：问句没写 `@` 时，C# 特性类还要在 scope 里有代码中的 `[X]` 贴用（`[A][X]`、跨行特性列表、`[method: X]` 都认，`cache[X]` 下标不算），
  TS 装饰器还要有 `@X` 贴用，才按注解处理。装饰器工厂本质是普通函数，词法判定总有边界（无分号语句、正则等），
  「没人贴用」兜住了误判：普通常量不会被升级为注解、其引用不会被当噪声过滤。不带后缀的 C# 特性类不做数据驱动判定。Java/Kotlin 不变。
- **处理用法按定义所在语言启用**（只有 scope 里有对应定义才启用，Java 外部注解如 `@RequestAttribute` 的 `import` 不受影响）：
  C# 认 `typeof(X)`、泛型实参、`is/is not/as X`、`GetCustomAttribute`/`GetMetadata`，以及类全名 `XAttribute` 在贴特性之外的任何位置
  （变量类型、强转、继承）——C# 只有贴特性时能省后缀；TS 认 `Reflect.get/has(Own)Metadata`、`Reflector.get*`，以及贴用 `@X`、
  声明、`import`/`export` 说明符之外代码里对 `X` 的任何引用（`this.reflection.get(X, …)`、`X.KEY`、`applyDecorators(X, …)`、`X<T>(…)`）。
- 问句里的 C# 写法 `[X]`、`` `[X(...)]` `` 与 `@X` 同义（下标、Markdown 链接、英文里的 `[Feature]` 不算）。
- 跨语言预过滤分组排在所有原有分组（含普通分组）之后，单组候选 ≤100、合计 ≤300（轮流取）：候选顺序的前缀与改前完全一致，全局上限只会截掉辅助候选。
- 原则：定义判定宁严（误判会把普通符号的引用当噪声过滤），处理用法宁宽（认漏了才会把处理方过滤掉）。
- 已知限制：NestJS 守卫只引用元数据键（`SKIP_AUTH_KEY`）而不出现装饰器名时，通道找不到守卫，靠语义召回；问句写 C# 特性全名
  （`AuthorizeAttribute`）而源码贴的是省略后缀的 `[Authorize]` 时，找不到贴用证据、不做数据驱动判定（问 `[Authorize]`、`@Authorize` 或
  `Authorize` 即可）；TS 的 `import { X as Y }` 与使用别名的代码被切到不同 chunk 时关联不上别名，那段代码可能被当作噪声；
  小写开头的装饰器（`@debounce`）不参与数据驱动判定；Python 装饰器未支持。

验证：用户服务器线上数据副本，旧二进制 4 轮、新二进制 2 轮各跑 16 题：新版 32 次结果里 31 次的文件集与旧版某一轮完全相同，
余下 1 次是「审计日志」题第 7 个文件在 3 个候选间轮换（旧版 4 轮里也在轮换，含弱线索 Elasticsearch，不经过新代码）；检索中位数 630–650 ms 对 611–638 ms。
测试机真实模型抽查 CleanArchitecture（C#）与 nestjs-boilerplate（TS）各 5 题，开/关 rerank 得分与旧版一致，
nestjs 题 `@Roles` 只贴装饰器的 `users.controller.ts` 不再进入通道输出。codex 审阅 17 轮（P1×1 越界 panic、P2×约 45），除「全名问法」「跨 chunk 的 import 别名」两条记为已知限制外均已修复。

**多目标问题按子问题重排（2026-12-10 补）**：
- **问题**：缓存过期后，带代码线索的多目标题里排在末尾的片段时有时无，例如「用户密码支持哪些加密方式，SM4 和 BCrypt 的实现在哪里」
  里的 `EncryptDecryptData`。它只回答「支持哪些加密方式」这一半，整句 rerank 分数贴着截断线；远端分数每次有细微波动，
  落在取整边界两侧（0.4996 与 0.5004）时取整后仍然不同。rerank 缓存只是把波动在 10 分钟里遮住，第一次碰巧算错还会被固定下来。
- **方案**：`oce-intent::split_target_queries` 把问题拆成子问题。目标 = `extract_ident_terms` 的强线索（大小写不敏感），
  按每个出现位置合并：同一个限定名里的几段（`.` 与 `::` 连接，与 `QUALIFIED_IDENTIFIER` 一致：`UserService.getUserById`、
  `UserService::get_user_by_id`）是一个目标，共享类名的不同限定名（`UserService.deleteUserById`）是另一个目标；
  合并后 2–4 个目标才拆；线索数达到提取上限 8 个（可能被截断，无从判断目标数）时不拆。不能安全拆分时也不拆：
  目标总共出现超过 32 次（含路径里的）；一个目标的外壳包住了另一个目标（`SM4Utils(user_id)`，名字与参数表之间可以有空白，
  全角括号同样认）；参数表认不出来（匹配括号时跳过字符串与转义，括号或字符串没闭合就算认不出）；目标或含外壳的区间挨着
  没能并入限定名的 `::`/`#`（`::Foo`、`Foo::<T>`、`` `Foo`::<T> ``、`Foo#bar`）、参数表后继续成员访问或下标
  （`getUserById(id).isActive()`）、调用链箭头（`A -> B`，`FLOW_ARROW`）；目标挨着 `<` 或位于 `<…>` 里（泛型
  `SM4Cipher<KeyType>`、`HashMap<UserId, UserData>`）。按字节扫描到第 33 次出现即停，长输入不会占住 worker。
  **总兜底**：返回前逐个校验子问题（通用的和每个目标的），任一不合格就整体不拆——括号 `()（）[]【】<>{}《》「」『』“”‘’`
  与引号、反引号配平；删除目标后不能新产生空括号（只剩空白、标点或连接词，如 `（）`、`（ / ）`、`<>`，按原文位置判断：
  删除处落在原文哪对括号、引号里就查哪对，原文本来就空的 `getUser()` 不受影响，也不能抵消别处新产生的空括号）；删除处两侧不留悬空的
  `+ / | & = < > * ^ ~ -`、箭头、`到`、`至`与左侧的`从`；不以右括号、分隔标点、运算符号或连接词开头（原问题本身这样开头的除外）。
  flask 基准里的 5 道多线索题：`轮换密钥（SECRET_KEY / SECRET_KEY_FALLBACKS）…`、`测试客户端（test_client / FlaskClient / …）…`
  （通用子问题剩空括号）、`register_blueprint 到 blueprint.register …`（悬空的「到」）、`用 ContextVar + LocalProxy …`
  （悬空的 `+`）都不拆；`请求结束时 teardown_request 和 teardown_appcontext 的清理流程` 照常拆成 3 个子问题。
  按 `，。；;,.!?！？` 与换行切子句（代码 token、反引号内、两个目标之间的逗号、紧跟标识符的点号如 `(id).value` 不切），
  不含目标的是通用子句。通用子问题 = 通用子句按原顺序拼接；没有通用子句时从子句里去掉全部目标与悬空连接词
  （`和`、`与`、`以及`、`、`、`and`、`or` …），只剩「的实现在哪里」「是什么」这类空话就不要通用子问题。每个目标一个子问题 =
  通用子句 + 含该目标的子句，其它目标连同写法外壳（`@X`、`` `X` ``、`` `[X]` ``、`[X]`、紧随的参数表）与悬空连接词一并去掉。
  上例拆成「用户密码支持哪些加密方式」「……，SM4 的实现在哪里」「……，BCrypt 的实现在哪里」。
- **管线**（`finish()` 的 API rerank 段）：拆分函数只返回子问题，管线把原问题本身也作为一个子问题排在最前（整句兜底），
  每个子问题对全部候选调用一次 rerank（`join_all` 并发）。**原问题定顺序，子问题只决定谁能进结果**：候选集是各查询幸存者的并集；
  原问题的幸存者用原问题自己的（取整后）分数与全序排在前面；只在子问题里幸存的候选排在其后，彼此按各子问题里的最高分排，
  分数封顶到原问题最后一个幸存者（同 `fill_to_min_keep`），且不参与源码优先重排，不会被排到原问题幸存者前面；
  置信度下限（`RETRIEVAL_CONFIDENCE_FLOOR`）对它们按封顶前的真实分数判断，封顶只用来维持顺序；原问题的幸存者没过
  最终下限、但在子问题里的真实最高分能过的，同样改作只在子问题里幸存的候选（封顶排序、可补位、可保底）；原问题一个幸存者
  都没有时退回按最高分排。合并结果与调用完成先后、候选输入顺序无关。（最初的「每个候选取各子问题里的最高分」会改变多目标题的排序：
  flask 下降约 0.65 分，`teardown_request 和 teardown_appcontext` 题第 1 名从正确文件换成了只匹配某个子问题的文件，故改为原问题定顺序。）
  **选择阶段「原问题的选择结果尽量不动」**（只在拆分时生效）：① 只用原问题的幸存者（源码优先重排、补足、置信度下限之后）
  选择并做标识符保底，结果与不拆分时一致；② 名额没满时，用只在子问题里幸存的候选按同样规则（单文件上限、重叠、字符预算）
  补选，已选的不动（`CoverageSelector::select_after`）；③ 每个子问题（含原问题）一组保底，成员按「该子问题分数 × 源码优先因子」
  排名，各组轮流、沿名次往下凑够 `RERANK_SPLIT_RESERVE`（默认 3）个「已在结果里或已插入」的成员（同文件重叠达到阈值算已在），
  缺的做最小改动插入、不重新跑选择器：所在文件已达单文件上限就挤掉该文件里按合并顺序最靠后的未受保护片段；否则名额满了
  先挤「所在文件已选了不止一段」的未受保护片段里最靠后的（每个文件尽量留一段，与选择器第一轮的思路一致），没有再挤全局最靠后的；
  超出字符预算按同样的先后继续挤；受保护的是标识符保底新补入的片段、标识符 `top_n` 分组里已入选并计入目标的成员（如处理类）
  以及本轮已计数、已插入的片段；子问题保底插入的总数自成上限 `final_select_k / 2`，不与标识符保底合计
  （曾按「一半减去标识符保底已补入数」计，SM4/BCrypt 题标识符保底补了好几个，通用子问题前 2 名只插进 1 个，
  EncryptDecryptData 关缓存 10 轮只有 8/10）；④ 有改动时，出现在合并候选列表里的片段按合并顺序稳定排序，
  不在列表里的（标识符通道补入的）保持原位；没有改动时原样返回，与不拆分时逐位一致。
  （此前子问题保底混进 `reserve_identifiers`：已入选的子问题第 1 名被当作受保护成员顶到最前面重新选择，第一轮每文件只取一段，
  原问题排第 1、第 3 的片段被同文件排第 9、10 的片段换掉；只在子问题里幸存的新文件片段也会在第一轮抢走原问题第二段的名额，
  flask teardown 题因此稳定掉分。）
  任一子问题调用失败、或 reranker 报告原样返回了候选（未评分：rerank 关闭时的 Noop、请求失败降级）时，整体回退到对原问题调一次 rerank 的原路径。
  「是否评分」由 `Reranker::rerank_checked` 显式报告（`OpenAIReranker`、模型分组的 `ChannelPoolReranker`（全部渠道失败、
  没有可发送的文档时报告降级）、`NoopReranker` 都实现了，凭据委托原样转发），不凭分数推断：
  精确召回候选原分数 1.0、重排分数取整后也是 1.0 时，分数上与降级无法区分。
  并集为空时与原逻辑一样回退到融合顺序。只记录子问题个数（`info` 日志），不记录问题原文，审计结构与数据库不变。
- **代价**：多目标问题的 rerank 调用次数 = 子问题数 + 1（上例 4 次），这些调用并发执行，墙钟约等于最慢的一次；各子问题各自进 rerank 缓存。
- **效果**：用户服务器副本上关掉 rerank 缓存，开/关拆分各跑 10 轮：上例 `EncryptDecryptData` 的出现次数从 3/10 变为 10/10，
  拆分后 10 轮结果完全一致（这是「取最高分」版本的实测；改为原问题定顺序后的复测见下面的验收记录）。
- **不拆分**（走原路径，与关闭开关逐位一致，由管线测试固定）：无代码线索、单目标、只有弱线索（`Feign`、`Camunda`）、超过 4 个目标（合并限定名后计）、线索数达到提取上限、目标出现超过 32 次、外壳包住另一个目标、参数表认不出来、
  残缺的 `::`/`#`、参数表后继续成员访问、调用链箭头、
  开启 LLM 重排（它需要整句的连续评分）、翻译模式（重排查询带整句英文译文）。
- **配置**：`RERANK_SPLIT_TARGETS`（默认 true）、`RERANK_SPLIT_RESERVE`（默认 3，范围 0–10，0 = 只合并分数、不保底）。
- **验收记录**（`b11a077`，即 rebase 到模型分组 master 之前的分支，用户服务器副本关 rerank 缓存各跑 10 轮，另加测试机真实模型基准）：
  - 保底名数：保底 2 名时「用户密码支持哪些加密方式，SM4 和 BCrypt 的实现在哪里」的 `EncryptDecryptData` 只有 6/10——
    通用子问题里它和 `GMSFUtils` 分数很接近、来回换位，另一个前 2 名通常是已在结果里的 `PasswordUtil`，每轮只能补进其中一个；
    保底 3 名时两种问法都是 10/10，10 轮的文件集完全一致，因此默认值由 2 改为 3。
  - 保底 3 名的基准（拆分开两轮、关一轮）：flask 开 86.99 / 86.98、关 86.99；cc-switch 开 79.14 / 79.21、关 80.46
    （关的多轮结果在 77.4–80.5 之间波动，cc-switch 没有会拆分的题）；RuoYi 开 86.51 / 86.34、关 86.43。
  - 用户的四条验收条件均已达标：flask 回到修复前基线（差值在波动范围内）；`EncryptDecryptData` 10/10；
    无线索题与修复前逐字一致、单线索题不拆分；子问题保底插入的总数不超过总名额的一半。
  - 代价：多目标问题的检索中位数约多 150 ms（并发的 rerank 调用变多），其它题不变。

### 9.12 嵌入平台与模型对比：讯飞 8B、moark 计费分档（2026-12-10）

二进制均为 master `d46c5c4`（CI 产物），OCE 配置同 §9.5（嵌入并发 4，top_k=30，final_select_k=10）。工具见
`oce-rs/tools/realmodel/README.md`（`profile-xfyun-*`、`profile-moark25-*`、`rerank-proxy.py`）。

**讯飞 MaaS `xop3qwen8bembedding`（Qwen3-Embedding-8B，截到 1024 维）对硅基流动 Qwen3-Embedding-0.6B**，rerank 两边都用硅基流动
Qwen3-Reranker-0.6B（只换嵌入模型）。讯飞的模型名不含 `qwen3-embedding`，OCE 不会自动加查询指令，评测里用 `EMBED_QUERY_INSTRUCTION`
显式设成与 0.6B 相同的指令（接入时也必须这样配，否则查询侧不带指令）。

| 基准 | rerank | 0.6B 得分 / Top-1 | 8B 得分 / Top-1 | 0.6B 建索引 | 8B 建索引 |
|---|---|---|---|---:|---:|
| openidea（30 题） | 关 | 42.90 / 9 | **57.38 / 13** | 1066 s | 1341 s |
| openidea | 开 | 57.56 / 14 | **72.13 / 19** | | |
| flask（100 题） | 关 | 80.13 / 76 | 82.25 / 78 | 7 s | 24 s |
| flask | 开 | 86.27 / 83 | 84.83 / 81 | | |
| cc-switch（100 题） | 关 | 68.69 / 62 | **75.61 / 71** | 53 s | 254 s |
| cc-switch | 开 | 79.06 / 76 | 80.94 / 78 | | |

8B 在大仓库和中文问英文代码的「组件在哪个文件」类题上提升明显（openidea 开 rerank +14.6 分），flask 持平（±1.5 分在波动内）；
检索延迟持平（查询嵌入 p50 约 130–160 ms）。代价是建索引慢：8B 单请求延迟高（每批 16 条约 1.3 s），并发 4 时被延迟而非限额卡住。
讯飞平台限流：约 20 QPS、20 并发、约 140 万 token/分（429 的 `error.code` 11202 / 11203 / 11210，无 `Retry-After`）；默认返回 768 维，
需显式传 `dimensions`；单请求「条数 × 维度」受其内部 gRPC 4 MB 上限约束（1024 维约 180 条）。

**moark 计费分档（实测，响应头 `x-inference-cost` 直接给出每笔费用）**：嵌入和重排都只看单个请求的条数（嵌入 `input` 条数、
重排 `documents` 数），≤25 免费，≥26 整笔输入 token 计费（Qwen3-Embedding-0.6B/8B、bge-m3、Qwen3-Reranker-0.6B 为 ¥0.07/百万，
Qwen3-Reranker-8B 为 ¥0.28/百万）；与 token 量无关（25 条 4.9 万 token 免费）；每个请求独立判定，无共享额度。

**moark 每批 16 对 25（openidea）**：建索引 751 s → 697 s（−7%；接口压测吞吐 +29%，端到端受客户端串行上传与 `max_batch_chars=32000`
限制），检索 p50 304 → 289 ms（查询只嵌入一条，与批大小无关），得分持平。对比硅基流动：建索引快 35%（无 429），检索慢约 115 ms
（关 rerank p50 289 对 175 ms）/ 约 190 ms（开 rerank 810 对 621 ms）。

**rerank 候选数 30 对 25（moark 嵌入 + moark 重排，代理逐条记录）**：

| 基准 | 候选 30 得分 / Top-1 | 候选 25 得分 / Top-1 | 收费请求占比 30 → 25 | rerank 费用 30 → 25 |
|---|---|---|---|---|
| openidea | 56.84 / 14 | 59.22 / 15 | 30/30 → 5/30 | ¥0.0248 → ¥0.0045 |
| flask | 86.30 / 83 | 86.95 / 84 | 100/100 → 14/100 | ¥0.0756 → ¥0.0112 |
| cc-switch | 78.96 / 76 | 75.71 / 72 | 100/100 → 22/100 | ¥0.0874 → ¥0.0218 |

候选 30 时每次检索约 1.1 万 token、约 ¥0.0008。`default_top_k` **不是送去重排的硬上限**：路径索引分支
（`merge_path_and_content`）在截断后再回填内容召回没覆盖的文件首 chunk（`PATH_TOP_K=20`），所以候选 30 时实际 30–49 个、
候选 25 时仍有 14–22% 的查询超过 25 个。要保证每次 ≤25 且不损失候选，需要在重排层把文档拆成多次请求再合并
（Qwen3-Reranker 逐文档打分，拆分不改变分数）。

**刚建完索引时的 p95**：大仓库建完索引的几十秒内标识符签名还在构建（日志「标识符签名未就绪」），这期间个别查询约 2 s，
所以 openidea 关 rerank 组的 p95 都在 2 s 左右；重启复用索引后没有这个现象，与嵌入平台无关。

### 9.13 模型分组与渠道负载均衡（2026-12-10，已上线）

设计见 [`model-groups-design.md`](model-groups-design.md)。一个分组 = 一个模型类（每种 kind 同时只启用一个），组内是同一模型在不同平台/密钥上的渠道，
每个渠道单独设模型名、密钥与限制（RPM、TPM、并发、单请求条数），按 priority 分层主备、同层按剩余额度比例分摊，429/5xx/超时/鉴权失败时冷却并组内切换；
RPM 与重排 TPM 为 60 秒精确滑动窗口，建索引为检索预留 10% 额度；重排按渠道「单次最多文档数」拆分请求并保证与不拆分逐位一致。
没有启用分组时行为不变（只看未归组凭据，再回落环境变量）。迁移 `0005_model_groups`；管理接口 `/admin/model-groups*`；面板 oce-admin 的「凭据」页新增分组区。

**开发与审阅**：契约 + 迁移由主会话定，存储层 / 渠道池 / 管理接口 / 面板四个子 agent 并行；codex（gpt-6.1-sol xhigh）审阅 5 轮
（P1 共 6 条、P2 共 20 余条，均已修复，第 5 轮未发现 P0/P1）。最终 workspace 773 个测试、clippy、fmt 通过。
**验证**：`tools/realmodel/groups-e2e.sh`（fake-model + `fault-proxy.py` 扮演渠道：额度大、额度小且 5% 返回 500、整体宕机；重排 ≤25 文档、RPM 120）
flask / cc-switch 两遍（无分组 / 分组）得分与逐题 top_paths 完全一致、0 报错、上游 0 次 429；面板经 Playwright 对真实后端联调；
线上数据副本上不分组与分组的 16 道原题前 3 名全部一致（不分组自身两遍完整列表一致 12/16，差异来自在线模型波动）。
**上线**：线上二进制 `e2b659af`（rust/model-groups），嵌入分组「Qwen3-Embedding-0.6B」含两个 moark 渠道（各 ≤25 条/请求、不限速），
重排分组「Qwen3-Reranker-0.6B」含硅基流动渠道（RPM 2000、TPM 100 万）；16 道原题检索两个 moark 渠道各 8 次、0 告警。
**注意**：数据库已应用迁移 0005，不含该迁移的旧二进制会因 sqlx `VersionMissing(5)` 启动失败；回退须先
`DELETE FROM _sqlx_migrations WHERE version = 5`（新表与新列对旧版本无害）再换回旧二进制，或恢复部署前的数据库备份。

### 9.14 嵌入渠道检索优先级：检索与建索引分开走（2026-12-10，已上线）

动机：moark 免费但单请求慢，硅基流动按量收费但延迟低；查询向量量很小，费用可忽略。嵌入渠道新增可选 `query_priority`
（面板「检索优先级」，留空 = 同 priority），检索路径（`embed_query`）按它分主备，建索引路径（`embed_documents`）仍按 `priority`，
两条路径互为备用；重排只在检索时调用，不读该字段。迁移 `0006_query_priority`。渠道池为两条路径各建一套分层与轮询游标
（codex 第 1 轮唯一的 P2：共用游标时交替调用会让检索总落在同层同一渠道，已修复并补回归测试；第 2 轮无问题）。
workspace 820 个测试、clippy、fmt 通过；面板经 Playwright 对测试机后端联调（设置、回显、清空发 0、分组卡片显示）。
**上线**：二进制 `93d61a37`；硅基流动 #6 priority 200 / query_priority 100，moark #1、#3 priority 100 / query_priority 200。
16 道原题查询向量 16 次全部落在硅基流动、moark 0 次，平均 686 ms（此前 moark 算查询向量 839 ms），前 3 名与此前一致 14/16，0 告警；
线上数据副本上传 6 个新文件建索引：moark 两渠道各 1 次、硅基流动 0 次，随后提问的查询向量走硅基流动。
**面板改为逐路径数值（同日）**：用户要求在页面上直接为检索、建索引分别配渠道。先做了「主用 / 备用 / 不用」下拉，用户反馈无法精确配置，
改为每个嵌入渠道两个数字框「检索」「建索引」（数字越小越优先、相同则按限额分摊、留空 = 这条路径不用），在分组卡片上失焦 / 回车即保存并热加载，
渠道对话框同样两个数字框。为表达「不用」，后端加渠道用途 `purpose`（all / query / index，迁移 `0007_channel_purpose`）：
不参与某条路径的渠道不进入该路径的分层、渠道数、可恢复渠道数与整轮超时；装配与启用时两条路径各自至少要有一个渠道。
codex 审阅：后端 1 轮无问题；面板 3 轮（第 1 轮 P1 一条：同一渠道两条路径连续编辑按旧对象覆盖，P2 四条；第 2 轮 P2 两条，均已修复）。
workspace 828 个测试通过；面板经 Playwright 对测试机后端联调（输入 / 失焦 / 步进 / 清空 / 两类拦截 / 连续编辑 / 0 优先级 / 对话框保存前复验）。
**上线**：二进制 `8541031b`（迁移 0007，线上渠道用途均为 all、优先级不变），16 题查询向量仍全部落在硅基流动、0 告警。
**注意**：数据库已应用迁移 0006、0007，回退须先 `DELETE FROM _sqlx_migrations WHERE version IN (6, 7)`（新列对旧版本无害）
再换回 `/opt/oce/bin/oce.ec44758.bak`（或只退 0007：删 version 7 后换回 `oce.93d61a37.bak`），或恢复 `/var/lib/oce-backup/20261210-155520`。

**备份清理（2026-12-11）**：按用户要求清理生产磁盘，上文提到的 `oce.ec44758.bak`、`oce.d46c5c4.bak`、`oce.e2b659af-groups.bak`
与 `/var/lib/oce-backup/20261210-123521`、`20261210-155520` 已删除，只保留上一版程序 `oce.93d61a37.bak` 与最新库备份
`/var/lib/oce-backup/20261210-164413`。

### 9.15 第六轮优化 opt6（codex gpt-6.3-astra 审阅第一批，2026-12-13）

**依据**：codex（gpt-6.3-astra，xhigh）对内存、检索速度、建索引速度、检索精度四个方向的只读审阅（共约 33 万字），用户批准先做
「第一批」：小改动、不重建索引、能用测试或评测证明。原 8 核测试机已撤：编译测试改用 GitHub Actions 的 `rust-dev.yml`
（`dev/**` 分支只跑 Linux fmt/clippy/test，结果写回 `ci-results` 分支，本机 `/root/.claude/oce-ci.sh` 推送并用 git fetch 取结果）；
真实模型评测改在生产服务器旁路端口（`/root/oce-eval/side.sh`，独立数据目录、复制线上模型分组：建索引走 moark、查询嵌入与重排走硅基流动，
关闭重排缓存），评测客户端在本机经 SSH 隧道跑（`/data/oce-eval/run.sh`）。三个子 agent 并行开发（idx6 建索引、qual6 检索、mem6 内存），
fix6 修审阅意见；codex 审阅 3 轮（第 1 轮 P1×2、P2×9；第 2 轮 P1×1、P2×5；第 3 轮 P1×2、P2×4，其中快照失败计数与 oce-perf 生效值两条已修，其余都是重分类与在途切块/嵌入的竞态、删除失败不重试等，对照原主分支 6e0a66d 属既有行为，见已知限制）。

**改动**
- 建索引：同步嵌入的 blob 组改为滚动补位（`EMBED_SYNC_GROUP_CONCURRENCY`，默认 2）；chunk 逻辑嵌入批可配（`EMBED_CHUNK_BATCH_SIZE`，默认 64）；
  过滤规则升级后被重新判为忽略的旧 blob 同时删路径向量（且不依赖路径索引开关）；没有有效 chunk 的 blob 不再嵌入/写入路径向量
  （路径命中靠首 chunk 回填，这类 blob 永远产生不了结果，只占路径 top-k 名额）。
- 模型渠道观测：`/admin/model-groups/runtime` 每渠道新增生效并发与装批上限、成功耗时 p50/p95、每请求条数分布与装批结束原因、
  在途积分（平均在途数、繁忙占比、峰值）、按流量类型（建索引正文 / 路径 / 查询）的请求数与 token；快照按固定锁顺序取，字段自洽。
- 检索：注解噪声剥离后按剩余命中重新计分（原来只清位图、分数照算）；请求内查询嵌入失败在同一请求内共享；多目标拆分重排
  子问题失败即丢弃其余子问题、原问题已评分直接复用（原问题总是先轮询，`biased`）；路径分支在翻译模式下同样把译句交给重排；
  `/admin/reports/retrieval` 新增 `recent_segments`（最近 512 次送重排候选数与输入量、拆分、查询嵌入、exact 执行情况）；exact 超时只由管线一层计时。
- 内存：`/admin/reports/storage` 新增进程内存、glibc 堆（mallinfo2）、SQLite 内存与两张向量表的分项内存；`/batch-upload`、`/admin/gc`、
  启动加载后主动请求整理堆（防抖、最小间隔）；路径表不再常驻 `path_document`，元数据字符串改 `Box<str>`；新增 `OCE_VECTOR_QUANT_PATHS`
  （默认开启）；SQLite 连接静默 `OCE_SQLITE_IDLE_RELEASE_SECS`（默认 30）秒后释放页缓存，回读池只留 1 条空闲连接。两个开关注册在 oce-config。

**撤回**：exact 的 scope 上限 2000→20000（生产检索范围中位数 3386，大部分查询不走 exact）。真实模型同一索引 A/B：openidea 59.8→58.1
（Q03 SFTP、Q24 TODO 退化），同一二进制设回 2000 即恢复 59.8。原因是大项目里 exact 候选以固定高分排在语义候选前面，把正确文件挤出
送重排的 30 个名额。默认值保持 2000；放开上限要先限制大 scope 下 exact 候选数并让它参与融合排序（第二批）。

**真实模型评测**（生产旁路，同一份索引换二进制，关重排缓存；基线 master 6e0a66d 两次）

| 数据集 | 基线 | 基线复跑 | 新版（查询期改动） | 新版全新建索引 | 新版 + 路径表关 int8 |
|---|---:|---:|---:|---:|---:|
| flask 100 题 | 86.3 | 86.2 | 86.8 | 86.2 | 85.6 |
| cc-switch 100 题 | 78.7 | 78.0 | 78.1 | 79.7 | 79.7 |
| RuoYi 29 题 | 86.4 | 86.5 | 86.4 | 86.5 | 86.4 |
| openidea 30 题 | 59.8 | 59.8 | 59.8（exact 2000） | 57.6 | 57.6 |

「全新建索引」一栏 openidea 的 57.6 与新代码无关：基线二进制在同一份新索引上同样是 57.6，差别只在 Q27（两个同名 `ru.json`，
标准答案只认其一，两次建索引的在线嵌入细微差异让两者对调）。路径表关 int8 没有精度收益、flask 还低 0.6，线上保持默认。
commonengine 生产快照 16 题 × 10 轮：SM4/BCrypt 两种问法 `EncryptDecryptData` 基线与新版都是 10/10；检索耗时 p50 558→556 ms、p90 1003→962 ms。

**建索引实验**（生产旁路全新建 openidea 9103 文件、约 2200 万 token，本机 Rust 客户端 sync，上传并发 2）

| 组 | 配置 | 耗时 | moark 单请求 p50 | 平均每请求条数 |
|---|---|---:|---:|---:|
| 1 | 基线 6e0a66d | 424 s | — | — |
| 2 | 新版默认（每渠道并发 4、字符上限 32k） | 414 s | 0.90 s | 14.8 |
| 3 | 并发 8、同步组 3 | 389 s | 1.75 s | 14.8 |
| 4 | 并发 8、同步组 3、字符上限 64k | 369 s | 2.11 s | 19.3 |
| 5 | 并发 12、字符 64k、逻辑批 100 | 368 s | 3.38 s | 21.2 |

所有组 moark 渠道繁忙占比 0.98–0.99、平均在途数贴着上限：**moark 每个密钥的吞吐基本固定**，加并发只是在对方排队（单请求耗时随并发线性变长）；
字符上限 64k 让「满字符」截断变成「满 25 条」，请求数减少 23%。调度侧已无明显余量，再提速只能加嵌入容量（更多密钥或付费溢出）。
线上采用第 4 组配置（moark #1、#3 `max_concurrency=8`、`max_batch_chars=64000`，`EMBED_SYNC_GROUP_CONCURRENCY=3`），每请求仍 ≤25 条。
内存：同一语料建完索引 90 秒后服务进程匿名内存 302 MB（基线）→ 242 MB（新版，主动整理与 SQLite 空闲释放生效）。

**已知限制**：重分类提交元数据后的向量删除失败不重试、在途切块/嵌入可能在重分类后写回 chunk 关联与向量、混合批次里旧 blob 清理失败时新 blob 已提交未入队（均与基线相同；彻底解决需持久化清理状态并按 blob 串行化，涉及迁移）；进程级 SQLite 空闲释放周期在同一进程多容器装配时
互相覆盖（标准单容器 `oce serve` 不受影响）；`OCE_VECTOR_QUANT`、`OCE_VECTOR_F16` 等旧开关写在 `--env-file` 里仍不生效；
声明的 rust-version 1.85 早已不准（代码大量使用 let chains、依赖 rmcp/sha2 要求 1.88），改它会引出全工作区 `collapsible_if` 连锁改动，留待单独处理。

### 9.16 第七轮优化 opt7（第二批：检索延迟与大范围 exact，2026-12-14）

**做法**：同第六轮（GitHub Actions 开发 CI + 生产旁路真实模型评测）；开发 CI 新增 `[ci-lock]` 模式（改依赖时由 CI 生成
Cargo.lock 补丁）。四个子 agent 并行：rr7 重排输入、ex7 大范围 exact、net7 网络层、mcp7 客户端并发。所有会改变结果或线上行为的
新功能都做成开关、默认关，实测后再决定。

**实测结论**（生产旁路，同一份评测索引或生产数据快照，关重排缓存）
- **重排拆批并发（只改配置）**：硅基流动重排渠道单请求文档数 不拆 / 25 / 15，flask、cc-switch 各 100 题交替两轮，
  重排 p50 448–470 ms 互相差不到 15 ms，拆得越细 p90 略差，得分不变。**不拆**。
- **重排输入 evidence 模式（rr7，已撤回）**：按 token 预算挑查询相关的证据窗口。送出 token 1.1 万 → 7.9k / 5.9k / 3.9k 时重排 p50
  只从 515–542 ms 降到 492–497 / 478–486 / 431–511 ms，而精度明显下降（evidence 8000：flask 86.3→84.3、openidea 57.6→50.6；
  6000：RuoYi 86.5→82.0；4000：flask 83.6、RuoYi 79.7）。结论：**硅基流动重排约 450 ms 主要是固定开销，与输入量弱相关**，
  减输入换不来多少延迟，整段代码（约 2200 行、7 个开关）撤回。
- **大范围受限 exact（ex7，保留、默认关）**：scope 超过 2000 时只查定义数少（默认 ≤8）的标识符、最多追加 5 条且排在语义候选之后、
  按加权 RRF 定序，不挤占送重排的 top_k。openidea 开关前后 57.6–57.8 互相一致（30 题只追加 1 条），不再出现第六轮的 58.1 退化；
  commonengine 生产快照 16 题文件完全一致，但受限 exact 执行 14 次命中 0 次——**符号表根本没有 `CestcIgnore`、`EncryptDecryptData`、
  `FeignClient`**：Java 符号提取认不出 `@interface` 等定义，又把各语言的 `let/const/var` 局部变量记成定义
  （openidea 的 `ssh` 有 65 处「定义」）。exact 在 Java 项目上要起作用，先要修建索引时的符号提取并重建索引（第三批）。
- **网络层（net7）**：五组配置各两轮（重启后首问 / 16 题稳态 / 空闲后首问）：
  默认 877 / 6341 ms 首问（第二轮冷启动尖刺），预热 648 / 611 ms，空闲 120 s 后首问 704–738 → 633–643 ms，稳态不变。
  HTTP/2 与预热交替三轮：稳态 p50 745/719、636/625、801/938 ms，差异小于上游波动。查询嵌入对冲 250 ms 在当前拓扑（备用是更慢的 moark）
  只触发 2 次、主渠道都胜出，没有收益。codex 审阅（P1×4、P2×9）后，**没有收益的对冲、HTTP/2（连同 h2 依赖）、可选整轮截止整体移除**；
  **保留并修好预热**：探针不带凭据（`GET {base}/models`，401 也算连接已建好，不占对方额度、不碰密钥）、日志只输出 origin、收到 429 按
  Retry-After 暂停该来源、关闭时立即退出；另保留两处默认更安全的改动：独立 10 s 建连上限（原来异常建连要等满 60 s）、
  查询路径读错误体最多 100 ms / 8 KiB（分组与单条凭据模式都覆盖，建索引不变）。
- **MCP 客户端（mcp7）**：同一工作区检索只在取 checkpoint 快照时短暂加锁，HTTP 期间不再持有运行时锁，同步只在推进 checkpoint 链时
  与在途检索互斥（写优先）；同步与异步入口共用每工作区 4 个名额。本地 mock 每次检索 500 ms 时 4 个并发调用最后一个 < 1.5 s
  （原来串行 > 2 s）；默认开启，`OCE_MCP_PARALLEL_RETRIEVAL=0` 恢复串行。MCP 黄金样本与 Python 兼容测试不改断言全过。
  快速重开（已有 checkpoint 时首次检索不等对账）因审阅指出可能用错项目的 checkpoint、且收益只约 0.6 s，已移除。
- **受限 exact 权重为 0** 时保留原融合顺序与分数、只在末尾追加（审阅 P2-8）。

**上线配置**：只新开 `OCE_MODEL_WARMUP=1`；其余新开关保持默认。

**第三批候选**：修 Java/多语言符号提取（`@interface`、enum、record；排除局部变量）并重建索引，再评估受限 exact；
增量更新复用未变片段的向量；向量库去掉重复正文（约 140 MB，需迁移）；Java/Vue 按语法切块（需重建索引）。

### 9.17 第八轮 opt8（第三批）审阅修复与回退

**回退流程**（审阅 P1-6：原文档只写了「关闭去重、等正文补回后换回旧二进制」，实际换不回去）。本轮对数据目录有三处旧二进制
（v0.3.1，`3e2e8da`，元数据库迁移 0001–0007）不认识的改动：迁移 0008（`chains.last_used_at`）、派生表 `symbol_backfill_meta`、
向量库正文去重。旧二进制的 `sqlx::migrate!().run()` 对库里多出的已应用迁移报 `VersionMissing(8)` 拒绝启动；若只像 §9.13/§9.14 那样
删迁移记录、保留新列（0005–0007 的新表新列对旧版本无害，那样做没问题），0008 的列留在库里会让之后再次升级时 `ADD COLUMN` 重复失败，
所以 0008 必须连列一起撤掉。经过验证的步骤（README「回退到旧版本」，端到端测试 `oce-app/tests/downgrade.rs`）：

1. 停服，`OCE_VECTOR_DEDUP_CONTENT=0` 用本版本启动，等 `/admin/reports/storage` 的 `vector.content.state` 变成 `local`
   （`last_error` 非空说明有正文没补回，先排查）；
2. 停服、备份数据目录；
3. `oce downgrade` 预演（检查向量库 `oce_meta.content_state` 为 `local` 或没有记录，打印将执行的语句），`oce downgrade --apply` 执行：
   一个事务里 `ALTER TABLE chains DROP COLUMN last_used_at`（SQLite 3.35+，内置 3.46）、`DROP TABLE symbol_backfill_meta`
   （再升级时按新规则重新回填，旧二进制期间写入的旧规则符号也会被重写）、`DELETE FROM _sqlx_migrations WHERE version = 8`。
   幂等；不跑迁移、不创建空库；库里有比 0008 新或失败未清理的迁移时拒绝；
4. 换回旧二进制。

验证：oce-db 测试比较「完整迁移后降级」与「只跑 0001–0007」两个库的每张表 `pragma_table_info`、外键、`pragma_index_list` /
`pragma_index_info` 与 `_sqlx_migrations` 的 (version, description, success, checksum) 完全一致，且用 0001–0007 的迁移文件构造的迁移器
（模拟旧二进制启动）在降级后的库上通过、在未降级的库上报错，再用完整迁移器升级回来 0008 重新应用；oce-app 端到端测试从默认去重建索引
走到降级被拒 → 关闭去重补回正文 → 降级 → 旧迁移器通过 → 再升级后旧 checkpoint 照常检索。旧二进制读向量库按列名
（`SELECT chunk_id, blob_name, vector, content_hash, content, …`、`INSERT OR REPLACE … (列名)`），不检查 `user_version`，
多出的 `embed_key` 列（可空）、部分索引与 `oce_meta` 表对它无害；`ident_sig_*` 派生表本轮未改结构。
PostgreSQL 对应 `ALTER TABLE chains DROP COLUMN IF EXISTS last_used_at` 等同样三句，**未实跑，只做了静态核对**。
第 1 步现在更严格：补回时有仍有效（blob 还在元数据库）却找不到正文的行，状态停在 `refilling`、`missing_rows > 0`，
不会误报 `local`（见下面 P1-5），此时不要继续降级。

**审阅修复**（codex 只读审阅 `3e2e8da..6ce5384`：P1×7、P2×10；生产是个人模式 SQLite，A 组全部修复并补 SQLite 失败场景测试）
- **P1-2 查缺与 checkpoint 之间的误删窗口**：新配置 `GC_RECENT_GRACE_HOURS`（默认 6，0 关闭），手动 GC、自动清理与按链删除
  （不再传 `None`）都不删 `last_seen` 晚于「本轮开始 − 宽限」的 blob；find-missing 对返回「已存在」的 ready blob 刷新 `last_seen`
  （先只读筛出一小时内没刷新过的，多数请求不开写事务）。第二道保护选「checkpoint 响应列出缺失成员」：checkpoint 在同一事务里、
  `touch_members` 之后查链里登记却已不存在的 blob，作为 `missing_blob_names` 返回（为空时不输出，响应逐字不变），oce-client 补传
  本地文件并等就绪、链不重建。理由：现有协议本来就允许「先声明成员、后上传」，补传只是一次普通上传；无变化同步不发 checkpoint，
  若改成「下次同步时发现」就得给每次同步加一次整链核对，而放在 checkpoint 里只多一条只读查询（4.5 万成员约几十毫秒，
  小于同事务里整链 `touch_members` 的写），旧客户端忽略新字段、行为与改动前相同。
- **P1-4 向量删除的代次**：GC 删向量前按 blob 占用进程内嵌入闸（`IndexingService::delete_vectors_if_gone`，与写向量的嵌入互斥），
  复核元数据库里确实已没有这个 blob 才删；被重新上传的跳过，正在嵌入的等它写完再复核。失败或被打断的名字留在内存里下一轮重试。
- **P1-5 关闭去重补回正文**：孤儿行（blob 已不在元数据库）删除；blob 仍在却找不到正文的行与游标同事务累计，走到终点时累计大于 0
  不推进到 `local`、游标归零保持 `refilling`；`oce_meta` 记录元数据库身份（此处为早期方案：sqlx 1 号迁移安装时间；已被 opt8-r2 的稳定标识取代），身份不同或向量库有行而元数据库
  `chunks` 为空时拒绝启动。
- **P2-1** 按链删除在一个写事务里锁链、取成员、删链。**P2-2** 链使用记录写失败重试、仍失败放开节流位；未写进库的使用 GC 当作在用；
  停机排空。**P2-3/P2-4** 回填抢锁失败按租约剩余时间退避重试；每次重写与完成在事务内校验租约令牌，失去所有权整批回滚。
  **P2-5** 符号排除表按语言限定（Python / Go / Rust / Java / Kotlin 不排除，JS/TS 只排 `extends`/`implements`/`enum`，C# 只排
  `class`/`struct`，通用规则保留原列表），JS 标识符可以以 `$` 结尾，`SYMBOL_RULES_VERSION` = 3（升级后自动回填）。
  **P2-6** 子集链推进出错时本地子集失效、下次按完整名单重建。**P2-7** Windows 前缀按实际组件边界比较与裁剪，筛选与裁剪共用一套规则。
  **P2-8** 签名跟随任务只持有弱引用，未经 shutdown 释放时 Drop 中止。**P2-9/P2-10** 迁移批与 VACUUM 的写闸随阻塞线程持有到真正结束、
  迁移连接可中断；收到停机信号先通知维护任务停下并中断 VACUUM，再排空 HTTP。
- **PG 专属 P1-1/P1-3/P1-7**：删 blob、删孤儿 chunk、回填重写、写切块关联前都先按主键顺序 `FOR UPDATE`
  锁候选行 / 父行，再用新语句复核；按链删除与 checkpoint 都先锁链行。PG 无法实跑，**只做了静态核对**；被并发清理删掉的 chunk
  会让同时写关联的建索引事务因外键失败而重试。**这只是这几条写路径各自内部有序，不是全局统一锁序**（见下文 opt8-r2 的 P2-新3）。

**已知限制**：向量删除复核与链使用记录只覆盖本进程（多实例共享一套库时别的实例的嵌入不经这个闸）；GC 待重试的向量删除只在内存里，
进程重启后残留的孤儿向量检索看不到，关闭去重补回正文时会被清掉。服务模式多实例部署时避免在大量建索引写入期间手动按链删除或跑
TTL 很短的 GC。按链删除刚同步过的链时，它独有的文件在宽限内保留（`skipped_recent`），留给之后的自动清理。

**opt8-r2 复审修复（fix8c）**：codex 第二轮复审（P1×6、P2×4）的处理——
- **P1-新1/新4 向量库身份**：改用元数据库 `oce_meta.instance_id`（随机 UUID）作稳定标识，向量库在去掉正文**之前**记同一个值
  （schema 0 升级：先记录身份、再去正文，顺序即如此）；已有身份且完全匹配时元数据库 chunks 为空也能启动（合法空库），启动后
  按 blob 存在性分批清孤儿（chunk 与路径向量，持写闸、放闸前同步内存表）；内容状态已是 `meta` 却没有身份记录的库只能启动、不做
  任何破坏性清理，日志给出人工确认的方法（P2-新1：补回时不再按 content_hash 判孤儿，统一走这条清理路径）。
- **P1-新2/新3、P2-新4 降级**：`oce downgrade` 先校验 `_sqlx_migrations` 的版本集合（恰好 0001–0007 或 0001–0008）与 checksum；
  实际检查向量库（元数据库有 chunk 却无向量文件 → 拒绝；有空正文行 → 拒绝）；补回宣布完成前全表核验空正文行（覆盖旧游标漏掉的行）；
  预演只读（只读连接、不创建文件、日志模式按文件头原样设置即不切换、向量库 `SQLITE_OPEN_READ_ONLY`）。
- **P1-新5/新6 checkpoint 缺失成员**：缺失成员含 `pending` / `error` 的已登记 blob；超过 5000 个带 `missing_has_more`；客户端循环
  补传、等就绪、再发 checkpoint 核验，直到全部就绪才提交；子集链同样处理；增量推进之后任何失败都持久失效本地 checkpoint。
- **P2-新2 符号**：JS 声明模式关键字与名字之间不跨行；排除表只对声明模式生效（`var implements = 3` 提取），修正非法 Go 样例，
  `SYMBOL_RULES_VERSION` = 4。
- **P2-新3 PG 锁序**：不改代码，文档如实写明：GC / 按链删除对候选 chunk 按序 `FOR UPDATE`，嵌入完成的 `UPDATE ... IN (...)` 与
  checkpoint 的整链 `touch_members` 不按同一顺序，**服务模式 PG 下可能死锁、由 PG 中止一方、重试即可**；不是统一锁序。

**opt8-r3 复审修复（fix8d）**：codex 第三轮复审（P1×5、P2×6）的处理——
- **P1-A/B 首次绑定**：无可信身份记录且向量库非空时，不再把「写入当前元库 UUID」当作确认；先抽样（≤2000 个 blob）核验在当前元库
  `blobs` 的比例 ≥ 95%（真配对的库只有极少孤儿，配错库比例接近 0），通过才记录身份并允许 `local → stripping`；不通过 / 元库身份写入失败
  保持 `local`、不记身份、不清孤儿，原因进 `vector.content.bind_blocked`。已有不同身份永不静默覆盖。向量库为空直接绑定。
- **P1-E/P2-B/P2-C 孤儿清理**：`sweep_orphans` 只在容器 `start()` 第一步（监听前、无并发 ingest / 嵌入）同步执行，需身份确认；
  先只读统计，孤儿行 >20% 视为配置错误拒绝清理（`sweep_skipped`）；补回完成以事务内实际剩余空正文行为准。清理批次的停机检查在取得写闸后
  再做一次；每批仍按「候选扫描 1000 行」限制（一个 blob 的全部行一起删），**已知限制**：未注册 `InterruptHandle`，且因只在监听前运行，影响有限。
- **P1-C 降级**：`verify_vector_matches_meta`：两边身份都有且不同 → 拒绝；元库有 ready 且有切块关联的 blob 时，向量库缺 `chunks` 表 / 为空 /
  抽样覆盖率 < 95% → 拒绝（不比较总行数）。
- **P1-D 客户端**：增量推进已有链前（取得写闸后）先持久清除本地 token（失败即报错、不发请求），`commit_sync` 同一事务写新 token；
  推进响应丢失、补传 / 提交失败、崩溃都由「token 已空 → 下次全量重建」覆盖。代价：推进请求本身失败也会触发一次全量重建。
- **P2-A**：`98b77ac` 的时间戳身份（`YYYY-MM-DD…`）视为未知身份，走关联核验重新绑定。
- **P2-D/E**：补传循环先判断最新响应再判断轮数；子集链遇到本地已无法提供的成员时本次失败并使子集失效。
- **P2-F**：JS/TS 保留字后名字可换行；`const enum` 只由声明模式提取、绑定模式排除 `enum`；`SYMBOL_RULES_VERSION` = 5。
  **已知限制**：`const enum /* 注释 */ Name` 不提取；`type` / `namespace` 后换行按语法不算声明。

### 9.18 第三批上线与收尾实验（2026-12-15）

**上线**：master `976f5a6` 部署到生产（部署前完整备份到 `/var/lib/oce-backup/20261214-164442/`，旧程序留 `oce.3e2e8da.bak`）。
启动后约 3 分钟内后台完成迁移 0008、首次绑定（关联核验通过）、向量库去正文与 VACUUM（1070 → 778 MB）、符号规则 v5 回填；
随后用 `/admin/chains/delete` 先预演、再删除 19 条与上层目录索引完全重复的单项目链（9792 blob、2.1 万向量，26 s），重启后
RSS 约 540 → 446 MB，片段向量 10.2 万 → 8.2 万、路径向量 4.2 万 → 3.3 万，剩 15 条链；SM4/BCrypt 原题照常命中。
同样的流程事先在生产快照上完整演练过一遍（数据与耗时一致）。

**近似双向复用**（`EMBED_REUSE_ACROSS_PREFIX`）：flask 先单独建索引，再以包含它的上层目录建索引、同一套 100 题（期望路径加
`flask/` 前缀）。开启：上层 562 个片段向量全部复用、路径向量照常嵌入，得分 87.1，上层建索引 2.5 s；关闭（全部重新嵌入）：85.9、
6.5 s；flask 自身多轮波动约 86.2–87.0。精度不降，改为**默认开启**。下层复用上层（客户端子集链）与上层复用下层（服务端拷贝片段向量）
都已具备；上层复用下层仍会让两份索引在内存里各占一份，直到旧的那份 30 天不用被自动清理（或用按链删除立即清掉）。

**Java / Vue 按语法切块**（分支 `worktree-agent-affcda67ef293762b`，开关 `CHUNK_JAVA_METHOD_SPLIT`、`CHUNK_VUE_SCRIPT_SPLIT`，**未合入**）：
RuoYi 29 题全新建索引对比，关 86.5 / 86.4、开 86.4 / 86.4，片段向量 1989 → 2215（+11%）；逐题有升有降（Q06 0.28 → 0.64、
Q24 0.75 → 0.96；Q21 0.85 → 0.64、Q13 0.98 → 0.87）相互抵消；没有 Vue 评测集。无净收益且要全量重建、多占 11% 向量，不采用。

**Windows**：master CI 上两个测试在 Windows 失败（向量库连接在容器停机后未全部关闭，导致降级预演后重命名文件报 os error 32；
VACUUM 时回读连接的 mmap 让文件无法截短）。修复：容器停机关闭向量库与回读池全部句柄；VACUUM 期间回读池静默（关空闲连接、
新连接不设 mmap）并检查 `wal_checkpoint(TRUNCATE)` 结果。Windows 测试通过；macOS Intel runner 当时持续排队超时被取消（未执行到测试），
与代码无关。

### 9.19 第九轮 opt9：标识符召回变慢与孤儿清理（2026-12-17）

**现象**：线上 `12678be` 运行三天后，同一条链、同几道带代码名的问题，`retrieval_metrics` 里「总耗时 − 已记录各阶段」
（≈ 标识符召回超出 dense 的部分；ident / lexical 阶段不落库）从部署当天的 48–160 ms（SM4 约 500 ms）涨到 150–650 ms。
质量没有下降（commonengine 16 题与部署当天一致）；重排 500–800 ms、查询嵌入约 100 ms 不变。

**原因**（生产快照旁路，`RUST_LOG=oce_store=debug` 看「标识符召回分阶段耗时」，磁盘实读 2 MB，纯 CPU）：
1. 签名表 `ident_sig_segs` 增量同步把改动文件里没变的 chunk 也重复追加，删掉的 chunk 条目只在整体重建时去掉，
   阈值是 2 倍 +1000：10.1 万条签名对 6.07 万 chunk，扫描变慢、候选名额被重复项占掉。强制重建后扫描 130–214 → 9–85 ms。
2. 不被任何链引用的 blob（增量同步替换下来的旧版本）按 `GC_TTL_DAYS` 要等 30 天：976 个 / 1.78 万片段，召回扫到再丢掉，
   也占向量内存。清掉后定位阶段 SM4 题 440 → 325 ms。两项都处理后回到部署当天水平。

**改动**
- 签名：SQLite 上增量只追加首次出现的内容（`NOT EXISTS` 更早的 blob_chunks 行；写事务串行，id 顺序即提交顺序），
  整体重建只收 `id <= fp` 引用的内容；PostgreSQL（BIGSERIAL 可能迟到提交）沿用逐窗口全部追加。残留超过
  `chunks × 1.25 + 1000` 即整体重建，没有新行时也核对；开始监听之前不做这种整理（`sync_before_listen`），
  监听后的预热 / 定期核对再做；增量提交后先发布就绪再整理。没有新内容时不读写尾段，尾段与水位同一事务。
- 重建代次：`ident_sig_meta.rebuild_from` 标记新一代起始段号，扫描只看已发布段（新旧两代同时可见会重复计数、挤掉候选），
  切换（删旧一代、撤标记、写水位与行数）同一事务；扫描后复核段号集合，变了就重扫，三次仍不一致报未就绪。
  遗留标记（重建被打断）：删掉标记之后的段并在同一事务里作废水位，完整重建（任何版本看到没有水位都会重建）；
  恢复成功前查询一律提示未就绪。
- GC：自动清理对不被存活链引用的 blob 用 `GC_ORPHAN_TTL_DAYS`（默认 3，不超过 `GC_TTL_DAYS`），手动 `/admin/gc` 仍按请求的
  `ttl_days`；`GcResult` / `GcStatus` 只加 `orphan_ttl_days`。检索带 `added_blobs` 时后台刷新其中已就绪 blob 的 `last_seen`
  （排序去重的 `added − deleted`、一小时一次、单任务 + 有界 FIFO 队列）。线上核对：全部检索都基于 checkpoint。
- GC 慢删：`symbol_occurrences.content_hash` 有级联外键却没有以它开头的索引，每删一个孤儿 chunk 整表扫 30 万行符号表，
  快照上 339 个旧版本文件一批 261 秒、整段持有写锁。启动时补建 `ix_symbol_occurrences_content_hash`（`oce_db::RUNTIME_INDEXES`，
  `CREATE INDEX IF NOT EXISTS`，不进迁移，回退到同为 0008 的旧版本不必降级；`oce downgrade` 顺带删掉，降级后 schema 仍与旧版一致）。

**生产快照实测**（新版程序、同一份快照）：启动补建索引 3.2 s，13 s 开始监听；监听后整理重建 10.1 万 → 6.07 万条签名 15 s；
首轮自动清理删 339 个超过 3 天的孤儿、7929 条向量 3.1 s（原 261 s）；commonengine 16 题与旧版同快照基线相比无丢失、多 1 个文件。
12-15/16 替换下来的 commonengine 旧版本要满 3 天后才清，定位阶段的收益随之到位。

**审阅**：codex（gpt-6.3-astra xhigh）8 轮。主要问题与处理：PG 迟到提交下去重会永久漏签（改为仅 SQLite 去重）；
重建切换期间漏召回 / 新旧两代重复计数（重扫 + 代次标记）；升级后首次启动在监听前整体重建（`sync_before_listen`）；
重建中断后新旧版本交替导致签名被清空或长期重复（恢复删段同事务作废水位 + 恢复中提示未就绪）；保活刷新的节流与并发。
**已知限制**：多实例下租约续期与写入不是原子的（过期持有者仍可能写标记或删段）；PG 未实跑；正常整理被打断后立刻回退旧版本，
旧版本会看到两代签名（回退前确认 `rebuild_from` 为空，见 README）；刷新 `last_seen` 尚未落库时恰好跑完的清理仍可能删掉刚过期的
`added_blobs` 文件；增量跨段写入中途退出、或 GC 删掉的内容之后又被重新上传，会留下少量重复签名条目（达到整理阈值才收回，
其间个别常见标识符的候选名额可能被挤占）；启动同步在读取遗留标记之前就失败（如磁盘满）时「恢复中」尚未设上；
停机取消同步任务时单飞标志不复位（重启即恢复）。审阅结论：个人模式单进程 SQLite 可以上线（第 8 轮）。

### 9.20 第十轮 opt10：HTTP 接口提升与重排字符预算实验（2026-12-19）

**起因**：dtp_java 里问「创建订单的接口」，Feign 客户端声明 `OrderFeignClient` 排第一，真正的门户接口
`PortalOrderController`（`POST /portal/v1.0/order/create`）第二。用快照旁路 + 本地转发代理抓到线上实际的重排请求：
30 个候选共 31,992 字，几乎每段都被截到约 1,100 字（保留开头）；Feign / 门户 / dorder 服务 `OrderController` 三段得分
0.9963 / 0.9946 / 0.9944，门户那段正好在 `create` 方法签名中间被截断。改成不截断、按查询取窗口、换 4B / 8B 模型，前三名顺序各不相同：
问题本身有歧义（门户层、dorder 服务各有一个创建订单接口，Feign 是后者的声明），模型分不出先后。

**重排字符预算实验（未采用）**：真实问题 118 次重排里 117 次超出 32,000 字，68% 的候选被截断、平均只保留 56%。
加了 `RERANK_CHAR_BUDGET` 做对比（生产旁路，新建的评测索引，关重排缓存；建索引那一轮基线为 86.2 / 80.6 / 86.5 / 57.5，轮间波动约 ±0.6）：

| 配置 | flask | cc-switch | RuoYi | openidea | 重排 p50 | 重排 p90 |
|---|---:|---:|---:|---:|---:|---:|
| 线上 c6d65d5（32000） | 86.2 | 80.0 | 86.3 | 57.6 | 520–548 ms | 651–730 ms |
| 新版，32000 | 86.3 | 80.6 | 86.3 | 57.8 | 522–545 ms | 639–682 ms |
| 新版，64000 | 86.8 | 78.2 | 84.7 | 55.6 | 670–708 ms | 845–1257 ms |
| 新版，不截断 | 86.9 | 77.5 | 84.3 | 55.6 | 660–712 ms | 840–959 ms |

给 Qwen3-Reranker-0.6B 看更多正文，三个数据集降 1.6–3 分、重排慢约 150 ms；12-14 往小调（evidence 窗口）同样降分，
32000 正是现有数据集上的最好点。整项撤回，预算保持硬编码 32000（不增加配置项）。

**HTTP 接口提升（采用，`oce-retrieval/src/endpoints.rs`，无开关）**
- 触发：问题在问 HTTP 接口。强信号「路由 / 控制器 / 端点 / 请求地址 / 请求路径」或 api、endpoint、route、url、controller、http、rest 整词；
  弱信号「接口」（只有它时，同时出现「实现类 / 接口实现 / interface / implements」按 Java interface 处理，不触发）；像路径的词先去掉。
- 做法：API 重排、源码优先排序之后，与第一名（`score × factor`）相差不超过 0.005 的连续头部里，定义了 Java 处理方法的片段稳定地排到最前，
  头部其余候选与头部之外的顺序不变。处理方法 = 代码状态下的 Spring `@XxxMapping` / JAX-RS `@GET` 等注解，后面的声明有参数列表并以 `{` 开始方法体；
  Feign 等声明式客户端以 `;` 结尾不算，类上的 `@RequestMapping`（后面是 class / interface / enum / record）不算，注释与字符串里的注解不算，签名被切断的不算。
- 只作用于模型评过分的幸存者：在续评分 tail、`RERANK_MIN_KEEP` 补足项、Symbol 意图提升之前；采用的结果不带模型分数
  （重排失败、未启用、显式报告未评分、全部被淘汰回退融合顺序）或用 LLM 重排时不做。

**定向评测**（生产快照，dtp_java 与 commonengine 里自动生成的「XX的接口」题：A 组 41 题 = 同一 `@Operation` 说明既在 Feign 声明里、
又在 Controller 处理方法上；B 组 20 题只有 Controller；期望答案为带该说明处理方法的 Controller 文件）

| 版本 | A 组第 1 名是 Controller | A 组前 3 | A 组 MRR | Feign 排在 Controller 前 | B 组第 1 名 | B 组 MRR |
|---|---:|---:|---:|---:|---:|---:|
| 线上 c6d65d5 | 19 / 41 | 28 | 0.590 | 13 | 10 / 20 | 0.555 |
| 新版 | 28 / 41 | 29 | 0.710 | 6 | 12 / 20 | 0.613 |

12 题名次变好、1 题 7 → 8；「创建订单的接口」变为门户 Controller 第 1、dorder `OrderController` 第 2、Feign 第 3。
commonengine 16 题文件集合与线上完全一致；4 个打分数据集不变（上表新版 32000 一行）；耗时不变（提升只在内存里扫描头部几个片段）。

**审阅**：codex（gpt-6.3-astra xhigh）。第一轮 3 个 P1：补足项（融合分数）可能被当成打平候选越过模型幸存者、Symbol 提升打乱降序后窗口失效、
用请求级未评分计数判断导致拆分回退结果与不拆分不一致——改为只在源码优先排序后的模型幸存者上提升、评分状态取最终采用的结果；
P2：注释 / 字符串里的注解、注释里的括号、record 类型声明、路径里的 api 误触发、强信号被 implements 排除、测试没真正覆盖降级保护。
第二轮无 P0 / P1、结论可以上线；顺手处理的 P2：路径只屏蔽路径片段本身（「哪个控制器处理/api/orders」仍触发）、明确在找声明式客户端的
声明（「Feign 接口声明在哪」）不提升、从块注释中间切开的片段遇到孤立的 `*/` 就放弃匹配，补了补足项落在窗口内与拆分重排三种采用结果的回归测试。
第三轮无 P0 / P1，可以上线。
**已知限制**：只认 Java 注解式写法（Kotlin、Spring 函数式路由、其它语言框架不处理）；拆分重排的子问题保底按原分数插回，
`final_select_k` 很小时可能把原问题第一名（如 Feign）插回挤掉 Controller；选择器第一轮跨文件铺开，同一 Controller 的第二段会排到
其他文件之后；两个都是 Controller（门户层与服务层）时谁先仍看重排分数；查询判定是关键词规则（中文路径里的「接口」会触发，
「Feign 调用的接口定义在哪个控制器」这类同时带客户端与声明字样的问题不提升）；从块注释中间切开、注释里恰好有完整方法头的片段仍可能误判。

## 10. 编译、测试与审阅流程

- **编译**：推送到 `https://github.com/Bahamutzd/oce.git` 的 `rust/rewrite` 分支，由 GitHub Actions `rust.yml` 构建；
  release 二进制以 tar 归档上传 artifact，测试机经 nightly.link 下载。测试机也装有 Rust 工具链（rsproxy 镜像）
  用于快速迭代编译，但**以 Actions 产物为准**。
- **测试机**：天翼云 8 核 16GB（Ubuntu 24.04），经本机反向隧道 `/root/.claude/bench-ssh.sh` 访问；联通 ECS 为备用跳板。
  工作目录 `/data/oce-bench/`：`oce-py/`（Python 基线）、`work/oce-rs/`（Rust 源码同步）、`corpora/`（评测语料）。
- **审阅**：框架与大致功能完成后引入 `codex review`（gpt-6.1-sol，xhigh），在审查副本里只审不改；第一轮 23 条已全部修复。
- **嵌入服务**：契约测试与性能测试用确定性假服务；检索质量对比（P6.2）需真实嵌入/rerank 服务，凭据只经
  `bench/profiles/secrets.env` 或环境变量注入，不入库、不进日志。
