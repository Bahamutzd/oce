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

待办（后续迭代）：真实嵌入模型下的质量对比、Windows/macOS 构建、Milvus REST 对真实 Milvus 的验证、codex 审阅。
已完成：CI 产物验证、bench 解耦（`oce bench serve --server-bin`）、Docker/发布流程、PostgreSQL 16 + Redis 7 真机验证
（门控测试全过；服务模式契约测试除「个人模式队列关闭」预期差异外全过；参数对齐后 flask 得分与个人模式一致）。

## 9. 编译、测试与审阅流程

- **编译**：推送到 `https://github.com/Bahamutzd/oce.git` 的 `rust/rewrite` 分支，由 GitHub Actions `rust.yml` 构建；
  release 二进制以 tar 归档上传 artifact，测试机经 nightly.link 下载。测试机也装有 Rust 工具链（rsproxy 镜像）
  用于快速迭代编译，但**以 Actions 产物为准**。
- **测试机**：天翼云 8 核 16GB（Ubuntu 24.04），经本机反向隧道 `/root/.claude/bench-ssh.sh` 访问；联通 ECS 为备用跳板。
  工作目录 `/data/oce-bench/`：`oce-py/`（Python 基线）、`work/oce-rs/`（Rust 源码同步）、`corpora/`（评测语料）。
- **审阅**：框架与大致功能完成后再引入 `codex review`（gpt-6.1-sol，xhigh），在审查副本里只审不改。
- **嵌入服务**：契约测试与性能测试用确定性假服务；检索质量对比（P6.2）需真实嵌入/rerank 服务，凭据只经
  `bench/profiles/secrets.env` 或环境变量注入，不入库、不进日志。
