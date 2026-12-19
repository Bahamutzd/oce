# OCE Rust（oce-rs）

[OpenContextEngine](../README.md)（Python 版）的 Rust 重写：**对外 HTTP 接口兼容**，内部实现按 Rust 习惯重构，
类型、函数、字段命名参照 Python 原代码。目标是更低的内存/CPU 占用与更快的索引与检索，同时单二进制部署。
总体方案与 HTTP 契约见 [`../docs/rust-rewrite-plan.md`](../docs/rust-rewrite-plan.md)。

## crate 结构与依赖方向

```
oce-core         领域类型、OceError、全部跨层 trait（仓储/UoW/向量/Embedder/Reranker/LLM/Queue…）、读模型
   ^
   |-- oce-db          sqlx 连接池（SQLite/PostgreSQL）、启动时自动迁移
   |-- oce-config      Settings 与环境变量加载、个人模式默认值
   |-- oce-chunk       切块（AST/递归/markdown/vue/jsp）、符号提取；tree-sitter grammar 编译期静态链接
   |-- oce-intent      查询意图规则与仲裁
   |-- oce-retrieval   检索管线、策略
   |-- oce-credentials 凭据解析
   |-- oce-store       仓储实现（依赖 oce-db）
   |-- oce-vector      向量索引：Milvus REST v2 / 嵌入式向量文件
   |-- oce-providers   embedder / reranker / LLM 客户端、限流与重试
   |-- oce-queue       Redis 队列 / 进程内队列
   |-- oce-metrics     监控写入与报表
   |-- oce-alloc       分配器维护：Linux glibc 下建索引后定期 malloc_trim（工作区唯一允许 unsafe 的 crate）
   `-- oce-app         应用层：各 crate 装配（Container）、worker、热改配置
         ^
         `-- oce-server  axum 路由、鉴权、CLI（bin: oce）
oce-client       客户端（独立，不依赖服务端 crate）：工作区同步、检索 CLI 与 MCP server（bin: oce-client、oce-client-mcp）
tools/fake-model  确定性的 OpenAI 兼容 embeddings/rerank/chat 替身（bin: oce-fake-model）
tools/baseline    与 Python 版的评测对比脚本
tools/client      Python / Rust 客户端端到端对照脚本
tests/contract    黑盒 HTTP 契约测试
```

依赖方向：叶子 crate 只依赖 `oce-core`（及少量同层的 `oce-db`/`oce-config`），`oce-app` 负责装配，
`oce-server` 在最上层；下层不得反向依赖上层。

## 本地构建与运行

要求 Rust >= 1.85（edition 2024）；客户端 `oce-client` 需要 >= 1.88（MCP SDK rmcp 3 的要求）。

```bash
cargo build --release --locked --bin oce

# 个人模式：在数据目录生成 .env（SQLite + 嵌入式向量文件 + 不启 worker）
./target/release/oce init --data-dir ~/.oce
# 填好 .env 里的 EMBED_* 等模型配置后启动
./target/release/oce serve --data-dir ~/.oce --host 127.0.0.1 --port 8986

./target/release/oce --version
```

`-v` / `-vv` 提高日志级别（须放在子命令之前）；`serve --env-file <path>` 加载指定 .env（最高优先级）。

## 客户端（oce-client / oce-client-mcp）

[Python 客户端 opencontextengine-client](https://github.com/oce-ai/oce-client) 的 Rust 改写：扫描本地工作区、
增量上传、维护 checkpoint，并通过命令行或 MCP 工具 `codebase-retrieval` 检索代码上下文。单个二进制、无需 Python。

**与 Python 版可以互换**：命令与参数、环境变量（`OCE_API_URL`、`OCE_API_KEY`、`OCE_WORKSPACE`/`OCE_WORKSPACES`、
`OCE_STATE_PATH`/`OCE_STATE_DIR`、`OCE_IGNORE`、`OCE_DEBOUNCE_MS`、`OCE_INITIAL_SYNC`、`OCE_READY_TIMEOUT`、`OCE_LOG_LEVEL`）、
`--json` 输出、状态库（`<workspace>/.oce-client/state.sqlite3`，两版可交替读写、不会重复上传）、忽略规则
（内置默认 < 运行时 < `.gitignore` < `.oceignore`，各级子目录的规则文件都生效）、MCP 工具定义与返回结构都相同，
配了 `--workspace` 的现有 MCP 配置只需把命令换成 Rust 版（没配时 Rust 版改为按需索引，见下）。

```bash
# 获取：CI 每次构建都产出三平台二进制（artifact oce-client-*），发版时为 oce-client-<版本>-<target> 压缩包；或自行编译
cargo build --release --locked -p oce-client

export OCE_API_URL=http://127.0.0.1:8986 OCE_API_KEY=<服务端 API_KEY>
oce-client --root <项目路径> sync --json
oce-client --root <项目路径> retrieve --json "请求鉴权在哪里实现？"

# MCP（stdio）：零配置，只给服务地址和密钥；模型每次调用传当前项目根目录，按需索引
claude mcp add oce -e OCE_API_URL=http://127.0.0.1:8986 -e OCE_API_KEY=<服务端 API_KEY> -- oce-client-mcp

oce-client --version   # oce-client 0.3.1 (commit 1a2b3c4d5e6f)
```

**MCP 推荐零配置**（MCPHub 等代理托管也一样）：只注册客户端本身和服务地址、密钥，不写任何项目路径；
可选 `--state-dir` 指定按需工作区的状态库目录。

```json
{ "mcpServers": { "oce": {
    "command": "oce-client-mcp",
    "env": { "OCE_API_URL": "http://127.0.0.1:8986", "OCE_API_KEY": "<服务端 API_KEY>" } } } }
```

- 没有配置固定工作区（`--workspace`、`OCE_WORKSPACE`/`OCE_WORKSPACES`）时以零个固定工作区启动，**不回退到当前目录**
  （代理托管时当前目录不是项目）。`tools/list` 里 `workspace_folder` 为必填，模型每次传当前项目根目录的绝对路径；
  省略时报 `workspace_folder is required: pass the absolute path of the current project root`。
- 传入的路径只要是已存在的目录就按需索引，不要求 `.git` 等项目文件：首次使用时后台初始同步，就绪前按 `ready_timeout`
  返回 indexing，之后增量同步。底线：文件系统根（`/`、`D:\`、UNC 共享根）、用户主目录本身及其上一级目录（如 `C:\Users`）
  被拒绝，报 `refusing to index <路径> : it is <原因>; ...`；不存在或不是目录的路径同样报错。
- 状态库：有 `--state-dir` 用它（文件名与固定工作区同一哈希规则），否则放在 `~/.oce/client-state`
  （Windows 为 `%USERPROFILE%\.oce\client-state`），不写进项目；`--state-path` 对按需工作区不生效。
- 同时活动（监听 + 索引线程）的按需工作区不超过 `--max-workspaces` / `OCE_MAX_WORKSPACES`（默认 8）：超出时停掉最久未使用
  且没有在途调用的那个（其状态库保留，再用时只做增量同步）；全部在用时允许暂时超出。Windows 上路径比较不区分大小写。
- **子目录复用上层目录的索引**（`--reuse-ancestor 0|1` / `OCE_MCP_REUSE_ANCESTOR`，默认 1）：传入的目录 X 位于本客户端
  已建索引的工作区根 R 之下（R 是固定工作区、正在使用的按需工作区，或状态目录里有 R 的状态库）时，不再为 X 单独建索引。
  同步仍以 R 为单位（R 的监听与增量同步照旧）；检索只查 R 中 `X 相对 R 的路径/` 之下的文件——服务端另建一条只含这些 blob
  的 checkpoint（blob 已就绪，不触发嵌入），R 的链推进后按差集跟进。返回给 AI 的结果与单独为 X 建索引时形式相同：
  `workspace_folder` 是传入的 X，结果片段的 `Path:` 行去掉 X 相对 R 的前缀（服务端返回 `dtp_web/src/a.js`，AI 看到
  `src/a.js`）；只改片段开头的路径行，代码正文不动。有多个祖先时取最近的。未在使用的 R 先核对：状态库完整
  同步过、记录的根路径与当前解析一致、服务端仍有它的链；R 的忽略规则排除了 X、或 R 不可用（链已被服务端清理、从未同步完）
  时照原样为 X 单独建索引，不会为了子目录去重建整个 R。X 以前单独建过的状态库保留但不再使用；R 可用后正在使用的 X 单独
  索引会被停掉。设为 0 时与以前完全相同。只在按需索引时生效（只配了固定工作区时仍只服务这些目录，与 Python 版一致）。
- 反方向不复用：先给子目录建了索引、后来又传上层目录时，上层目录照常单独建索引。服务端按「相对路径 + 内容」识别文件，
  同一个文件在子目录索引里的路径缺少上层前缀（`src/a.js` 而不是 `dtp_web/src/a.js`），blob 名也就不同：把它们放进上层目录的
  checkpoint 会让上层的结果路径缺前缀、分不清属于哪个子目录，上层目录其余的文件也仍要单独建；子目录那份不再被使用后
  由服务端的定期清理回收。
- 配置了固定工作区时与 Python 版相同：只服务这些目录，只有一个时 `workspace_folder` 可省略。
- 兼容项：`--workspace-root PATH`（可重复）/ `OCE_WORKSPACE_ROOTS`（按平台路径分隔符分隔）仍可用，作为可选的范围限制：
  只接受这些目录本身及其下的目录（按解析后的真实路径判断，`..` 与符号链接都逃逸不出去），可与 `--workspace` 同用。
  `--allow-any-workspace` / `OCE_ALLOW_ANY_WORKSPACE` 已不需要：仍被接受、不会报错，但不起作用。

**版本号带提交号**：`oce-client --version`、`oce-client-mcp --version`、`oce --version` 都输出形如
`oce-client 0.3.1 (commit 1a2b3c4d5e6f)` 的一行，服务端 `/version` 另有 `commit` 字段。提交号在构建时按
`OCE_GIT_COMMIT` → `GITHUB_SHA` → `git rev-parse HEAD` → `unknown` 的顺序取前 12 位：CI 与发版产物、GHCR 镜像都带提交号，
自行 `docker build` 时用 `--build-arg OCE_GIT_COMMIT=$(git rev-parse HEAD)` 传入（构建上下文里没有 `.git`）。

Rust 版新增的选项（CLI 全局参数与 `oce-client-mcp` 参数同名）：

- `--upload-concurrency` / `OCE_UPLOAD_CONCURRENCY`（默认 2，1 = Python 版的串行上传）：同时在途的 batch-upload 请求数。
- `--http-timeout` / `OCE_HTTP_TIMEOUT`（秒，默认 300；Python 版固定 60）：个人模式服务端在 batch-upload 请求内同步完成嵌入，
  大批次遇到模型限流时会超过 60 秒。
- 上传后等待就绪改为退避轮询（0.25 s 起、上限 2 s，总时长不超过 HTTP 超时；Python 版只等 5 秒，服务模式下大仓库会误判失败）。
- `oce-client-mcp --parallel-retrieval 0|1` / `OCE_MCP_PARALLEL_RETRIEVAL`（默认 1）：MCP 工具调用在同一工作区内的检索可以并发
  （最多 4 个同时在途，超出的排队）：持有工作区名额的调用只在取 checkpoint 快照时短暂加锁，远程请求在锁外；后台同步推进
  checkpoint 时等在途检索结束，检索不会用到同步到一半的状态。返回的 `elapsed_ms` 仍只算远程请求本身。设为 0 时检索全程持有
  工作区锁、同一工作区串行（与 Python 版相同）。作为库使用时的同步入口（`codebase_retrieval()`、`WorkspaceIndexer::retrieve()`）
  不受它影响，始终串行。
- `oce-client-mcp --reuse-ancestor 0|1` / `OCE_MCP_REUSE_ANCESTOR`（默认 1）：子目录复用上层目录已建的索引，见上文。

修正的 Python 版缺陷：服务端数据被重置或 checkpoint 被回收后会整体补传并重建（Python 版只新建空链、检索缺内容）；
运行中修改 `.gitignore`/`.oceignore` 立即生效；`remove` 后 `sync` 不会被磁盘扫描覆盖；FIFO 等非普通文件不再导致扫描卡死；
状态库放在工作区内时不会触发监听自循环。实测数据见 [`../docs/rust-rewrite-plan.md`](../docs/rust-rewrite-plan.md) §9.10。

## 服务模式与 Docker

服务模式使用 PostgreSQL + Redis（可选 Milvus），数据库迁移在启动时自动执行，无需单独运行 alembic。

```bash
# 构建镜像（上下文为 oce-rs/；需要 BuildKit）；提交号经 build-arg 传入，不传时 --version 显示 commit unknown
docker build --build-arg OCE_GIT_COMMIT=$(git rev-parse HEAD) -t oce-rs .

# 个人模式单容器：数据都在 /data 卷
docker run -p 8986:8986 -v oce_data:/data -e API_KEY=changeme -e EMBED_API_KEY=... oce-rs

# 服务模式：oce + postgres + redis（向量默认用 /data/oce_vectors.db，Milvus 段在文件中注释可选）
docker compose up -d --build
```

镜像为多阶段构建，运行层基于 `debian:bookworm-slim`，以非 root 用户（uid 10001）运行，`EXPOSE 8986`，
自带基于 `/health` 的 HEALTHCHECK。发布标签 `rust-vX.Y.Z` 会由 CI 推送 `ghcr.io/<owner>/oce-rs:<version>` 与 `latest`。

## 配置要点

配置全部来自环境变量，**与 Python 版同名**（`DB_URL`、`MILVUS_ENDPOINT`、`REDIS_URL`、`WORKER_ENABLED`、
`API_KEY`、`ADMIN_API_KEY`、`EMBED_*`、`LLM_*`、`RERANK_*`、`RETRIEVAL_*`、`CHUNK_*`、`MONITORING_*` 等），
定义见 `crates/oce-config/src/settings.rs` 与 `loader.rs`。

- `DB_URL`：`sqlite+aiosqlite:///...`、`postgresql+asyncpg://...`（也接受 `postgres://`）。
- `MILVUS_ENDPOINT`：`http(s)://` 开头走 Milvus REST v2，否则视为本地嵌入式向量库文件路径。
- 未设置 `DB_URL` / `MILVUS_ENDPOINT` / `WORKER_ENABLED` 时落到 `--data-dir` 下的个人模式默认值。

- `OCE_VECTOR_F16`（默认开启，`off` 关闭）：个人模式向量库的精排副本存 f16（每行 1024 维省 2 KB），分数与 f32 误差约 1e-5 量级。
- `OCE_VECTOR_CONTENT_RESIDENT`（默认关闭，即 chunk 正文不常驻内存，检索命中后按 chunk_id 回读；`on` 恢复常驻，
  检索每次少一次主键回读、约多占正文大小的内存）。
- `EMBED_TPM_LIMIT`（默认 0 关闭）/ `EMBED_TPM_BURST_TOKENS` / `EMBED_TPM_OPTIMISTIC_START`：嵌入请求按 token 速率预限流，
  每次 HTTP 尝试前准入、用响应 usage 校准估算、429 时所有请求共享冷却。硅基流动推荐 `EMBED_TPM_LIMIT=1200000`、
  `EMBED_TPM_BURST_TOKENS=2000000`（openidea 建索引 429 从 972 降到 200，耗时不变）。
- `RETRIEVAL_IDENT_ENABLED`（默认开启）：问题里有代码线索（`@注解`、`BCrypt`、`SM4`、snake_case、反引号等）时，按标识符在代码里出现的位置召回（含引用，
  grep 式，不受 2000 文件上限），并在最终结果里为每个标识符保底（不会被同一问题里其它目标的结果挤掉）。`RERANK_MIN_KEEP`（默认 0 = 不补足；设为 N 则幸存者不足 N 个时补足）：rerank 幸存者过少时补足。
  注解按定义数据驱动识别（Java `@interface`、Kotlin `annotation class`、C# `class XAttribute : Attribute`、TS 装饰器工厂），
  问句里写 `@X`、`[X]` 或只写 `X` 都一样；有定义/处理用法时，只贴注解的位置不进入通道输出。
  见 [`../docs/rust-rewrite-plan.md`](../docs/rust-rewrite-plan.md) §9.11。
- `RERANK_SCORE_PRECISION`（默认 3）/ `RERANK_CACHE_SIZE`（默认 512，0 关闭）/ `RERANK_CACHE_TTL_SECONDS`（默认 600）：结果确定性。
  远端 rerank 分数每次有细微波动，边界候选时有时无；分数先取整到 N 位小数再排序、比较 `RERANK_MIN_SCORE`，rerank 输出同分按路径、起始行、内容哈希排；
  再加进程内 LRU 缓存（键 = 查询 + 模型 + 按序候选内容哈希），候选不变时同一问题结果逐位一致（取整消不掉跨越取整边界/阈值的抖动，缓存补上）。
- HTTP 接口提升（无开关）：问题在问 HTTP 接口时（「路由 / 控制器 / 端点 / 请求地址」或 api、endpoint、controller、http 等整词；
  只有「接口」一个信号、同时又说「实现类 / interface / implements」时按 Java interface 处理，不算），API 重排后与第一名相差不超过
  0.005 的头部里，定义了 Java 处理方法的片段（Spring `@XxxMapping`、JAX-RS `@GET` 等注解且方法带方法体）稳定地排到最前，
  Feign 等声明式客户端的同名声明（方法以 `;` 结尾）排在其后；模型明确拉开差距的不动。重排失败、未启用、全部被淘汰回退融合顺序、
  用 LLM 重排时都不做。见 [`../docs/rust-rewrite-plan.md`](../docs/rust-rewrite-plan.md) §9.20。
- `RERANK_SPLIT_TARGETS`（默认开启）/ `RERANK_SPLIT_RESERVE`（默认 3，范围 0–10，0 = 不保底）：多目标问题按子问题分别重排。
  问题里有 2–4 个强代码线索（如「用户密码支持哪些加密方式，SM4 和 BCrypt 的实现在哪里」）时，拆成通用子问题
  （「用户密码支持哪些加密方式」）与每个目标一个子问题，连同原问题本身（整句兜底）各自对全部候选并发 rerank。
  原问题定顺序，子问题只决定谁能进结果：原问题的幸存者按原问题的分数排在前面，只在子问题里幸存的候选排在其后
  （分数封顶到原问题最后一个幸存者），不会丢掉、也不会挤到整句重排本来留下的候选前面；
  每个子问题（含原问题）排名前 `RERANK_SPLIT_RESERVE` 的候选保证进入最终结果（子问题保底插入的总数不超过总名额的一半），
  原问题的选择结果尽量不动：先只用原问题的幸存者选择，名额没满才用子问题候选补足，子问题保底按最小改动插入
  （先挤同文件多出来的片段，再挤按合并顺序最靠后的未受保护片段；插入总数不超过总名额一半），补进来的片段按合并顺序摆放，不顶到最前面。拆出的子问题必须完整（括号引号配平、没有空括号、删除处不留悬空的 `+`、`到` 等），
  否则整体不拆。
  只与其中一个目标相关的片段不再因整句分数贴着截断线而时有时无。代价：这类问题的 rerank 调用次数 = 子问题数 + 1（并发执行）。
  无线索、单目标、只有弱线索（`Feign`）、超过 4 个目标、线索过多、写法无法安全拆开（调用链箭头、连续调用、泛型等）、
  开启 LLM 重排、翻译模式都不拆分，与关闭时一致；任一子问题调用失败或降级时回退到整句重排。
- `RETRIEVAL_EXACT_LARGE_SCOPE_BLOBS`（默认 0 = 关闭）/ `RETRIEVAL_EXACT_LARGE_SCOPE_MAX_HITS`（默认 5）/
  `RETRIEVAL_EXACT_LARGE_SCOPE_MAX_DEFINITIONS`（默认 8）：大检索范围的受限精确召回。
  检索范围超过 `RETRIEVAL_EXACT_MAX_SCOPE_BLOBS`（默认 2000）、不超过本上限时仍查符号表，但只用范围内定义/端点片段数不超过
  `MAX_DEFINITIONS` 的标识符（连同小写变体计数；`SSH`、`TODO` 这类缩写会命中几十处 `let ssh = …`、`const todo = …`，被跳过），
  候选至多 `MAX_HITS` 条，去重后只追加在语义融合结果末尾（分数 0）：语义候选的顺序与分数原样保留、一个都不会被挤出
  送重排的名单（名单最多多出 `MAX_HITS` 条），追加候选分数为 0：重排正常时由模型重新评分；重排关闭或降级时它们只会在置信度下限大于 0 时被滤掉，下限为 0（默认）时可能为文件多样性占用结果名额。范围不超过 2000 时的完整模式不变。
  `/admin/reports/retrieval` 的 `recent_segments.exact.full` / `.limited` 分别给出两种模式的执行次数与命中数。
- `OCE_MALLOC_TRIM_INTERVAL_SECS`（默认 10，0 关闭）：Linux glibc 下，建索引之后按此间隔调用一次 `malloc_trim(0)`，
  把分配器留住的空闲堆内存还给系统（大仓库建完索引可少占约 200 MB）；其它平台无效。
  `/batch-upload`、`/admin/gc` 处理完与启动加载完成后也会请求一次整理（约 1 秒内合并，两次整理至少间隔一个检查周期）。
- `OCE_SQLITE_IDLE_RELEASE_SECS`（默认 30，0 关闭）：向量库与元数据库的 SQLite 连接静默满这么久后释放页缓存，
  向量库回读连接池只保留最近用过的 1 条空闲连接；只在空闲时做，不影响热查询。
- `OCE_VECTOR_QUANT_PATHS`（默认开启）：设为 `off` 时只给路径表关闭 int8 粗排副本（路径检索改为对 f16 副本精确扫描），
  生产规模约省 28 MB；`OCE_VECTOR_QUANT=off` 时两张表都没有 int8 副本。
- `OCE_MODEL_WARMUP`（默认 0，生产建议 1）/ `OCE_MODEL_WARMUP_IDLE_SECS`（默认 45）：启动后、以及查询路径空闲超过该秒数后，
  对查询嵌入与重排首选渠道所在来源的根路径发一次 `GET {scheme}://{host}:{port}/`（不带凭据、不带端点路径与查询、不推理，
  不计入渠道统计；任何 HTTP 响应，含 401 / 404，都说明连接已建好）预先建好 TCP/TLS 连接，
  避免空闲后第一问付建连与凭据解析的代价（实测冷启动首问出现过 6.3 s，开启后约 0.6 s）。
  收到 429 时按 `Retry-After`（没有则 60 s 起指数退避，上限 30 min）暂停对该来源的预热；日志只记来源（`scheme://host:port`）与渠道 ID。
  限制：探针沿用模型 HTTP client 的重定向策略（根路径若返回 3xx 会被跟随，硅基流动根路径直接回 404 不受影响）；
  同一来源一轮只探一次、优先共享直连连接池，单独走代理的渠道的连接池不保证被预热。
- `OCE_HTTP_POOL_IDLE_SECS`（90）、`OCE_HTTP_TCP_KEEPALIVE_SECS`（15）、`OCE_HTTP_CONNECT_TIMEOUT_SECONDS`（10）：
  模型 HTTP 连接参数（协议只用 HTTP/1.1）；建连上限只截住异常建连，正常建连在百毫秒级。
- 查询路径（查询嵌入，分组渠道池与单条凭据 / 环境变量回退模式）读错误响应体最多 100 ms、8 KiB（建索引不变），错误分类只看状态码与 `Retry-After`，只影响错误信息完整度。
- `EMBED_CHUNK_BATCH_SIZE`（默认 64）/ `EMBED_SYNC_GROUP_CONCURRENCY`（默认 2）：建索引的逻辑嵌入批大小与同步上传同时在途的
  blob 组数（滚动补位）。渠道实际单请求条数、字符上限、并发在模型分组的渠道上设置（`max_batch_size` / `max_batch_chars` /
  `max_concurrency`）；moark 每个密钥的吞吐基本固定，并发调高只会拉长单请求耗时，见方案 §9.15。
- `EMBED_REUSE_VECTORS`（默认开启）：增量建索引复用向量。嵌入前按「嵌入输入指纹」（嵌入配置指纹：模型 / 分组 model、维度、
  文档侧 input_type、切段窗口与重叠 + 含 `File:` / `Scope:` 头的完整嵌入文本的 sha256）查向量库，逐字相同的输入直接把原始向量
  写成新 blob 自己的行（chunk_id、行号、检索范围、GC 都不变），同一轮里相同的输入只嵌入一次；路径不变时路径向量同样复用。
  同一配置下复用的向量与重新嵌入逐位相同（确定性假模型端到端验证），换模型、维度、切段参数、路径或作用域都不会命中。
  升级前写入的行没有指纹，文件改动一次之后开始受益。关闭时送模型的输入与旧版完全一致（新行照样记指纹）。
  `/admin/reports/storage` 的 `vector.embed_reuse` 给出复用、同轮去重、实际嵌入条数与节省的嵌入条数。
- `EMBED_REUSE_ACROSS_PREFIX`（默认开启，需同时开 `EMBED_REUSE_VECTORS`；实测精度不降、上层目录建索引快一半多）：上层目录复用下层已建索引的片段向量。
  例如先以 `S` 为根建过索引（`src/a.vue`），再为包含它的上层目录建索引（`dtp_web/src/a.vue`）：精确指纹没命中的片段，
  若旧路径是新路径去掉若干整段前导目录（`xsrc/a.vue` 不算 `src/a.vue` 的上层）、且嵌入输入除 `File:` 行外完全相同，
  就复用旧向量（新行记的是旧输入的指纹，精确复用不受影响）。路径向量不跨前缀复用。复用的向量来自 `File:` 行不同的输入，
  会改变检索结果，精度待实测；条数见 `vector.embed_reuse.chunk_prefix_reused`。
- `OCE_VECTOR_DEDUP_CONTENT`（默认开启）/ `OCE_VECTOR_VACUUM_AFTER_DEDUP`（默认开启）：元数据库是 SQLite 文件时，个人模式向量库
  不再重复保存 chunk 正文，检索命中后按 content_hash 从元数据库 `chunks` 表批量回读（扫描线程内同步、预编译语句，结果逐位不变）。
  存量由后台任务在线分批去掉（每批 1000 行一个短写事务、批间放开写入，游标存在向量库 `oce_meta` 表，可中断、重启接着做），
  完成后做一次 VACUUM 收回磁盘（需约两倍新文件大小的临时磁盘，期间暂停向量写入，检索不受影响）。进度见 `vector.content`。
  元数据库身份用稳定标识：去掉正文**之前**，在元数据库 `oce_meta` 表里写一个随机 UUID（键 `instance_id`，一次写入、之后不变；
  不依赖迁移时间），并把同一个值记到向量库 `oce_meta.meta_db_identity`。之后 `DB_URL` 指向别的库（标识不同）、或没有身份记录
  而元数据库 `chunks` 为空（像是启动时新建出的空库）、向量库有行，拒绝启动并说明原因，而不是检索读出空正文。
  - **首次绑定先做关联核验**（生产 schema 0 升级、没有身份记录、或 98b77ac 记录的旧时间戳身份）：向量库为空（新装）直接绑定；
    非空时从向量库按 blob 均匀抽样（至多 2000 个），要求它们登记在当前元数据库 `blobs` 里的比例 ≥ 95%，才在元数据库生成 UUID、
    记到向量库、允许 `local → stripping`。核验不通过（`DB_URL` / `MILVUS_ENDPOINT` 指错、元数据库是新建的空库或别的实例）、
    或元数据库身份写不进去：**保持 `local`、不去正文、不清孤儿，不记录身份**，服务照常启动、检索不受影响，原因在
    `vector.content.bind_blocked`、日志为 error。已记录的身份与当前元数据库不同时从不静默覆盖（正文在元数据库时拒绝启动，
    正文仍在向量库时保持 `local` 并报 `bind_blocked`）。
  - **孤儿清理**只在容器 `start()` 的第一步（开始监听、worker、自动 GC 之前）同步执行，且需要身份确认；先只读统计孤儿行占比，
    超过 20% 判定为疑似配置错误，**拒绝清理并告警**（`vector.content.sweep_skipped`）；运行期间不再有绕过嵌入闸的删除路径。
    **身份完全匹配**时即使元数据库 `chunks` 为空也能启动；该情形孤儿占比为 100%，因此不清理（向量库里的残留检索看不到，
    宁可不删）。清理计数见 `vector.content.orphan_rows_deleted`。
  关闭开关补回正文时，元数据库里找不到正文的行计入 `missing_rows`，**事务内实际还有空正文行时不会宣布回到 `local`**，保持
  `refilling`（检索照常从元数据库回读）、`last_error` 说明原因，下次启动重新补一遍；完成与否只看最后一批事务内全表实际剩余的
  空正文行（补回期间被 GC 删掉的行不再算缺失）。
  启动顺序：迁移在 `start()` 时与标识符预热、符号回填并行开始（只写向量库、元数据库只读，没有写锁冲突）；VACUUM 排在
  符号回填这一轮之后、再等向量写入静默 60 秒；停机时迁移在当前一批后退出、进行中的 VACUUM 被中断回滚（下次启动续做），
  都在连接池关闭之前收尾。停机顺序：收到 SIGTERM / Ctrl-C 先通知维护任务（正文迁移、VACUUM、自动清理、符号回填、
  标识符跟随）停下并中断 VACUUM，再排空在途 HTTP 请求（VACUUM 持写闸期间等着写向量的上传不会把停机拖到 VACUUM 做完），
  最后收尾并关闭连接池；迁移批与 VACUUM 在阻塞线程里持有写闸直到真正结束，停机返回时不会还有迁移在写库。
  关闭开关会把正文补回向量库（之后才能退回不认识去重的旧二进制，完整步骤见下文「回退到旧版本」）。
- 观测：`/admin/model-groups/runtime` 的每个渠道给出生效的并发与装批上限、成功请求耗时 p50/p95、每请求条数分布与装批结束原因、
  平均在途数与繁忙占比、按流量类型（建索引正文 / 建索引路径 / 查询）的请求数与 token；`/admin/reports/retrieval` 的
  `recent_segments` 给出最近 512 次检索送重排的候选数与输入量、拆分子问题数与最慢一路、查询嵌入、exact 执行情况的 p50/p95；
  `/admin/reports/storage` 给出进程内存、glibc 堆（在用 / 空闲 / 可归还）、SQLite 内存与两张向量表的分项内存。

### 索引清理（GC）

**默认每天自动清理一次 30 天没被使用的索引**（服务启动 10 分钟后跑第一轮）。「使用」指同步（客户端推进 checkpoint 链）
或检索（检索请求带 checkpoint 时刷新这条链的 `last_used_at`，同一条链约 10 分钟最多写一次，后台写、不阻塞检索）。

- 链：`max(最后同步, 最后检索使用)` 早于 TTL 的链被删除（只删工作集记录，不影响其它链）。
- blob（文件的切块、符号与向量）：**不被任何存活链引用**，且 `last_seen`（最后上传或随所在链同步的时间）早于
  `GC_ORPHAN_TTL_DAYS`（默认 3 天，不超过 TTL）时才删除。增量同步替换下来的旧版本文件就是这种 blob，留着只占向量内存、
  拖慢标识符召回；客户端之后若还要用到，会经查缺或 checkpoint 的 `missing_blob_names` 补传。
  只检索、长期不同步的工作区，链本身存活，它的文件一个都不会删；多条链共享的文件只要还有一条链存活就保留。
  队列里正在嵌入的 blob 跳过。删除分批（每批一个短写事务，批间暂停让出写锁），删前在同一事务里复核引用与 `last_seen`。
- **宽限**（`GC_RECENT_GRACE_HOURS`，默认 6 小时）：手动 GC、自动清理与按链删除都不删 `last_seen` 晚于「本轮开始 − 宽限」
  的 blob，TTL 再短也一样。客户端查缺（find-missing）发现某个文件已存在就不上传，要等别的文件嵌入完才提交 checkpoint；
  查缺命中的已就绪 blob 会刷新 `last_seen`（一小时内刷新过的不再写，多数查缺请求不开写事务），这段窗口里它不会被清掉。
- **checkpoint 报告缺失成员**：checkpoint 在同一事务里检查链里登记的 blob 是否都还在**且已就绪**，不在或状态是
  `pending` / `error` 的（窗口超过宽限、宽限关闭、PostgreSQL 并发、被别的上传重新登记却没嵌入成功）作为
  `missing_blob_names` 返回；一次最多 5000 个，超出时响应带 `missing_has_more: true`（为空 / 无更多时不带这些字段，
  与原来逐字相同；旧客户端忽略它们）。oce-client 循环处理：补传本地仍有的文件、等就绪、再发一次 checkpoint 核验，
  直到本次全部成员都就绪才提交本地同步结果；子集链同样处理。增量推进已有链之后，补传 / 等就绪 / 再核验的任何一步失败，
  本地 checkpoint 持久失效，下次同步按全量名单重建链（避免本地名单与服务端已推进的名单漂移）。
  oce-client 收到后补传本地仍有的这些文件并等就绪，链不必重建。
- **向量删除复核**：元数据提交删除之后再删向量；删之前按 blob 占用进程内的嵌入闸、复核元数据库里确实已没有这个 blob，
  期间被重新上传的不删（它的新一代向量不会被迟到的删除清掉）。删除失败或被停机打断的名字留在内存里，下一轮清理开头重试；
  进程重启后残留的孤儿向量检索看不到（范围按 blob 过滤）；开启去重且元数据库身份已确认时，启动后会按 blob 存在性自动清掉。
- 检索的链使用记录写库失败会重试，仍失败则下一次检索再写；本进程里还没写进库的使用，自动清理把这条链当作在用。
- 被清理的工作区再次使用时服务端对旧 checkpoint 返回 404，oce-client 会自动重建链、只补传服务端缺失的文件。
- 升级宽限：迁移 0008 把已有链的 `last_used_at` 回填为迁移时间（迁移前没有检索使用记录），升级后头 `GC_TTL_DAYS`
  天自动清理不会删任何已有链；确定不要的旧链用下面的按链删除立即清理。

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `GC_AUTO_INTERVAL_HOURS` | 24 | 自动清理间隔小时数；0 = 关闭自动清理 |
| `GC_TTL_DAYS` | 30 | 多少天没被使用算过期；0 = 关闭自动清理 |
| `GC_ORPHAN_TTL_DAYS` | 3 | 自动清理里不被任何存活链引用的 blob 多少天没上传 / 同步算过期（超过 `GC_TTL_DAYS` 时按它）；设成与 `GC_TTL_DAYS` 相同即恢复旧行为 |
| `GC_AUTO_INITIAL_DELAY_SECONDS` | 600 | 启动后首次自动清理前等待的秒数 |
| `GC_BATCH_SIZE` | 500 | 每批（一个写事务）最多删除的 blob 数（手动 GC 与按链删除同样适用） |
| `GC_RECENT_GRACE_HOURS` | 6 | 宽限小时数：最近这么久被上传 / 同步 / 查缺命中过的 blob 不删；0 = 不设宽限 |

运维接口（运维 key）：

- `POST /admin/gc` `{"ttl_days":30,"dry_run":true,"limit":1000}`：手动清理，规则同上（链与 blob 都按 `ttl_days`，不用 `GC_ORPHAN_TTL_DAYS`）；
  `dry_run` 默认 true，`limit` 为本次最多检查的过期 blob 数。
  响应在原有字段外新增 `deletable_vectors` / `deleted_vectors`（片段向量条数，按切块关联行计）、`batches`、`elapsed_ms`。
- `GET /admin/chains`：列出全部链（`chain_id`、`version`、`total_blobs` 成员数、`created_at`、`updated_at` 最后同步、
  `last_used_at` 最后检索使用、`last_active_at`、自动清理开启时的 `expires_at`）。
- `POST /admin/chains/delete` `{"chain_ids":["<chain_id 或 checkpoint 令牌>"],"dry_run":true}`：删除指定链（一次最多 100 条），
  再删只属于这些链的 blob（仍被其它链引用的不删）；返回找到 / 删除的链数、不存在的链 ID、可删 / 已删的 blob 与向量数。
  `dry_run` 默认 true，先看结果再带 `"dry_run":false` 执行。锁链、读成员、删链在同一个写事务里，删掉的就是读到的那个版本。
  只属于这些链、但在宽限内刷新过的 blob 不删，计入新字段 `skipped_recent`（刚同步过的链被删时它的文件会留到之后的自动清理）。
- `GET /admin/reports/index-inventory` 新增 `gc` 字段：自动清理是否开启、间隔、TTL、是否正在运行、下次运行时间与最近一次自动清理的结果
  （只在内存里，重启清零）；每轮结果同时写 info 日志「索引自动清理完成」。

会删数据的清理（手动 GC、按链删除、自动清理）同一时刻只有一个，冲突时手动接口返回 409、自动清理跳过本轮；dry_run 不受限。

已知限制（服务模式）：PostgreSQL 下删除 blob、清理共享 chunk、符号回填重写与写切块关联都先按主键顺序锁住候选行 / 父行、
再用新语句复核（读已提交下单条 `NOT EXISTS ... FOR UPDATE` 只按新行版本重算本表条件），这些并发保护只做了静态核对、
**PG 未实跑**；被并发清理删掉的 chunk 会让同时写关联的建索引事务因外键失败而重试。**这不是一套覆盖所有写路径的统一锁序**：
GC / 按链删除对候选 chunk 按序 `FOR UPDATE`，而嵌入完成（`mark_embedded` 的 `UPDATE ... WHERE content_hash IN (...)`）与
checkpoint 的 `touch_members`（整链 `UPDATE`）并不按同一顺序加锁，所以**服务模式 PG 下 GC / 按链删除与嵌入完成可能死锁**，
由 PG 中止其中一方（报死锁错误），重试即可（下一轮清理或重新同步）；不影响单进程 SQLite 的个人模式。向量删除复核与链使用记录只覆盖本进程
（多实例共享一套库时别的实例的嵌入不经这个闸）。服务模式多实例部署时，请避免在大量建索引写入期间手动执行按链删除或
TTL 很短的 GC，自动清理保持默认的每天一次、30 天 TTL。

### 符号回填与标识符数据预热

符号表（`symbol_occurrences`，精确召回 exact 用）按文件语言提取：`let/const/var` 只在 JS/TS（含 Vue/Svelte）里且只记顶格或
`export` 的声明，其它语言的局部变量不记；Java/C# 认注解类型（`@interface`）、无修饰符的接口方法与带空格的泛型返回类型。
规则有版本号（`oce_chunk::SYMBOL_RULES_VERSION`），**升级后服务启动时自动按新规则回填存量符号**：从已存的切块正文重新提取，
不重新切块、不重新嵌入；按文件名顺序分批，每批一个短写事务（期间被重新索引或删除的文件跳过，符号没变的文件不写），
游标与该批一起提交，停机后下次启动从游标续跑；批间停顿不短于该批耗时。进度表 `symbol_backfill_meta` 不进迁移，回退旧二进制无影响。

重启后的第一个带代码线索的问题原来要为标识符通道的冷读多付约 2 s（签名列、候选出现位置与正文都是随机读，
重启加载向量库后操作系统页缓存多半已被挤出）。现在开始监听后在后台追平签名水位并按顺序预读这些表与索引的页（只读、不改结果）；
之后定期跟随新写入，在查询到来之前补齐签名。每个进程的第一次标识符召回、以及超过 500 ms 的召回会记 info 日志
「标识符召回分阶段耗时」（等水位 / 读签名列 / 定位 / 读正文 / 验证），慢在哪一段一眼可见。

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `OCE_SYMBOL_BACKFILL` | 1 | 启动时规则版本有变化就自动回填；0 = 只能手动触发 |
| `OCE_SYMBOL_BACKFILL_BATCH` | 200 | 回填每批文件数（每批一个写事务） |
| `OCE_SYMBOL_BACKFILL_PAUSE_MS` | 100 | 回填批间最短停顿毫秒（同时不短于该批耗时） |
| `OCE_IDENT_WARMUP` | 1 | 标识符数据启动预热（追平签名 + 预读数据库页） |
| `OCE_IDENT_FOLLOW_SECS` | 5 | 签名跟随周期秒数（新写入静默一个周期、最长 60 秒后补齐）；0 = 关 |

运维接口（运维 key）：

- `GET /admin/symbols/backfill`：回填状态（`rules_version` 当前规则版本、`done_version` 库里已完成的版本、`state`
  `idle` / `up_to_date` / `running` / `done` / `failed` / `stopped` / `busy`、`total_blobs`、`processed_blobs`、
  `rewritten_blobs` / `unchanged_blobs` / `skipped_blobs`、删除与插入的行数、`started_at` / `finished_at`、`last_error`）。
- `POST /admin/symbols/backfill?force=true`：立即返回当前状态，回填在后台进行；已在跑时不重复启动，
  版本已是最新且不带 `force` 时不做事，`force=true` 从头重跑（例如恢复了旧备份）。
- `GET /admin/reports/storage` 新增 `symbol_backfill`（同上）与 `ident_warmup`（预热状态、完成时间、耗时、追平的签名数、
  预读的表 / 行 / 正文字节数、跟随同步次数与最近一次时间）。预热完成、回填开始与完成各有一行 info 日志。

与 Python 版行为不同之处：

- **个人模式向量库**：用嵌入式向量文件 `oce_vectors.db` 替代 Milvus Lite（Python 版同进程累积占用大量内存）。
- **tree-sitter grammar 编译期静态链接**：不再运行时安装/加载语言包，单二进制即可运行。
- **不支持热重载**：`serve --reload` 仅为兼容参数，被忽略。
- **修正的 Python 版已知问题**（方案 §5.4）：checkpoint 版本条件更新、LLM 重排候选不再被提前截到 10 条、
  路径索引校验 blob_name 且空 scope 返回空、始终校验 LLM 证书、同一查询请求内 embedding 缓存且 dense/exact 并发召回、
  符号只在切块后提取一次、`MONITORING_FLUSH_MAX_BUFFER` 按文档语义实现。
- **GC 不再误删在用的索引**：Python 版链只按最后同步时间过期、blob 只看 `last_seen`，只检索不同步满 30 天的工作区会被整个删掉；
  这里链按同步与检索使用中较晚者过期，blob 必须不被任何存活链引用才删（迁移 0008 新增 `chains.last_used_at`）。
  另有宽限窗口（`GC_RECENT_GRACE_HOURS`），find-missing 命中会刷新 `last_seen`，checkpoint 响应可能多出 `missing_blob_names`。

### 回退到旧版本（v0.3.1）

本版本对数据目录有三处旧二进制（v0.3.1，`3e2e8da`）不认识的改动：元数据库迁移 0008（`chains.last_used_at` 列），
派生表 `symbol_backfill_meta`，以及向量库正文去重（各行 `content` 为空、正文在元数据库）。直接换回旧二进制会因 sqlx
`VersionMissing(8)` 启动失败；只删迁移记录、留着新列又会让之后再次升级时重复加列失败；正文没补回时旧版本检索读到空正文。
经过验证的回退步骤（端到端测试 `crates/oce-app/tests/downgrade.rs` 按同样顺序走一遍，并用 0001–0007 的迁移器模拟旧二进制启动）：

1. 停服，在 `.env`（或 `--env-file`）里设 `OCE_VECTOR_DEDUP_CONTENT=0`，用**本版本**重新启动；
2. 等 `GET /admin/reports/storage` 的 `vector.content.state` 变成 `local`（后台分批把正文补回向量库，`cursor` / `cursor_end`
   是进度）。停在 `refilling`、`missing_rows` 大于 0、`last_error` 非空说明有仍有效的行在元数据库里找不到正文，
   补回不会宣布完成：先按去重说明排查（`DB_URL` 是否指向原来的库），重新上传或重建这些文件后重启再等，不要继续；
3. 停服，备份整个数据目录（`oce.db*`、`oce_vectors.db*`）；
4. `oce downgrade [--data-dir …] [--env-file …]`：预演，检查并打印将执行的语句；确认无误后加 `--apply` 执行。
   先校验目标库确实是 OCE 的元数据库：`_sqlx_migrations` 的版本集合必须恰好是 0001–0007 或 0001–0008、每条 checksum 与本二进制
   内嵌的迁移一致，否则拒绝（`DB_URL` 配到别的 SQLx 项目时不会动它）；再**实际检查**向量库：元数据库里有 chunk 记录却找不到向量库
   文件、向量库里有空正文行（不论记录的状态是什么）都拒绝。预演全程只读：元数据库用只读连接（不创建文件、不切日志模式，
   WAL 库只读打开可能留下空的 `-wal` / `-shm`），向量库以只读方式打开；`--apply` 才用读写连接（同样不切日志模式）。
   它在一个事务里 `DROP INDEX IF EXISTS ix_symbol_occurrences_content_hash`（启动时补建的性能索引，见下）、
   `ALTER TABLE chains DROP COLUMN last_used_at`、`DROP TABLE symbol_backfill_meta`、
   `DELETE FROM _sqlx_migrations WHERE version = 8`；不跑迁移、不创建数据目录或空库，已降级过的库什么都不做；
   向量库正文不在本地（状态不是 `local`）、库里有比 0008 更新或失败未清理的迁移时拒绝（退出码 1，不改库）；
5. 换回旧二进制启动。

降级后元数据库的表、列、外键与索引与只跑 0001–0007 建出的库一致；向量库多出的 `embed_key` 列、`oce_meta` 表与部分索引
旧版本不读（按列名读写），无需处理。之后再升级到本版本：迁移 0008 重新应用（已有链的 `last_used_at` 回填为迁移时间），
符号按新规则重新回填一轮，去重开关打开时正文再次在线去掉。

服务模式（PostgreSQL + Milvus，没有正文去重）同样可用 `oce downgrade --env-file <服务模式 .env> --apply`，
等价于在一个事务里执行（**PG 未实跑，只做了静态核对**）：

```sql
DROP INDEX IF EXISTS ix_symbol_occurrences_content_hash;
ALTER TABLE chains DROP COLUMN IF EXISTS last_used_at;
DROP TABLE IF EXISTS symbol_backfill_meta;
DELETE FROM _sqlx_migrations WHERE version = 8;
```

**启动时补建的性能索引**：`ix_symbol_occurrences_content_hash`（`symbol_occurrences.content_hash` 有指向 chunks 的级联外键，
没有它时 GC 每删一个不再被引用的 chunk 都要整表扫一遍符号表、整段持有写锁）。每次启动 `CREATE INDEX IF NOT EXISTS`，
首次在大库上要几秒。不进迁移：旧版本程序遇到不认识的迁移会拒绝启动，而多一个索引对它无害，回退到上一个同为迁移 0008 的版本
（如 `12678be`）直接换回程序即可，不必降级。

**回退前确认没有进行中的标识符签名重建**：`SELECT v FROM ident_sig_meta WHERE k = 'rebuild_from'` 应为空（重建通常在启动后
一分钟内、或删除大量文件后的整理时进行，十几秒到几十秒）。有值说明重建还没切换完，旧版本不认识这个标记，会同时看到新旧两份签名
（重复条目会挤占候选名额）；先用本版本再启动一次等它完成再换。

## 测试

```bash
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo fmt --all --check
```

- **契约测试**（`tests/contract`，pytest + httpx，只走 HTTP，可对 Python 与 Rust 实例同时验证）：
  `./tests/contract/run-contract.sh http://127.0.0.1:8986`，细节见 [`tests/contract/README.md`](tests/contract/README.md)。
  需要配置好 embedding/rerank（可用 `oce-fake-model`）并关闭 LLM intent。
- **评测对比**（`tools/baseline`）：`run-baseline.sh <python|rust> <flask|cc-switch>`，
  两版在同配置、同模型替身下对跑并采样 RSS/CPU，见 [`tools/baseline/run-baseline.sh`](tools/baseline/run-baseline.sh)。
- 依赖 PostgreSQL / Redis / Milvus 的测试在对应环境变量（如 `OCE_TEST_PG_URL`）未设置时跳过。

## 实测对比（2026-12-08，真实模型）

同一台 8 核测试机、同一套评测题（flask、cc-switch 各 100 题）、同一评分代码、同一模型（硅基流动
`Qwen/Qwen3-Embedding-0.6B` + `Qwen/Qwen3-Reranker-0.6B`）。BCE 为 better-context-engine（关闭 LLM 路径，检索总是带重排）。

| 指标 | 基准 | **Rust OCE** | Python OCE | BCE |
|---|---|---:|---:|---:|
| 准确率（开 rerank） | flask / cc-switch | **86.4 / 76.8** | 79.2 / 68.4 | 68.4 / 63.5 |
| 准确率（关 rerank） | flask / cc-switch | **79.0 / 70.1** | 71.4 / 61.1 | — |
| 索引耗时 | flask / cc-switch | **5.1 s / 52 s** | 未单独测（含 100 题总耗时 225 s / 2573 s） | 16 s / 626 s |
| 检索 p50（开 rerank，含模型往返） | flask / cc-switch | **618 / 624 ms** | 1544 / 19791 ms | 约 800 / 2600–3100 ms |
| 服务进程峰值内存 | flask / cc-switch | **40 / 49 MB** | 324 / 830 MB | 209 / 209–261 MB（另有 PostgreSQL） |

速度优化前后（`oce-perf`，进程内零延迟 embedder，只测 Rust 自身开销）：索引 cc-switch 24.2 s → 8.8 s；
2 万文件 / 16.5 万向量规模下单请求检索 p50 578 ms → 31 ms、8 并发吞吐 4.1 → 34.8 qps。

核数受限（`taskset` 1/2/4/8 核，cc-switch 1030 文件，checkpoint 检索）：

| 核数 | 单并发 p50 | 峰值 qps | 索引耗时 |
|---|---:|---:|---:|
| 1 | 5.5 ms | 56 | 19.7 s |
| 2 | 4.8 ms | 111 | 13.3 s |
| 4 | 4.7 ms | 188 | 11.7 s |
| 8 | 4.8 ms | 259 | 9.6 s |

线程池按可用核数（含 cgroup `cpu.max` 配额）自动缩放；少核时加并发只是排队，不会因线程过多而变慢。
测试机是云主机，宿主机对每个 vCPU 有约 30% 的 CPU 配额节流（满载时 steal 约 70%），绝对吞吐偏保守、p95/p99 有 60–80 ms
的节流尾巴；A/B 对比均为同一时段交替运行。

大仓库（openidea，7432 文件 / 82 MB 文本 / 45,246 chunk）：本地假模型下建索引 95–130 s；真实模型下建索引的瓶颈在模型服务
（硅基流动受 TPM 限额约 1060 s，moark 无限流 627 s），服务进程 CPU 只用约 2 分钟；经 opt3/opt4 两轮优化，重启后常驻约 195 MB、
检索后约 230–245 MB（最初 453 / 489 MB），启动加载约 3 s，检索 p50 93 ms
（关 rerank，含在线查询嵌入）。详见 [`../docs/rust-rewrite-plan.md`](../docs/rust-rewrite-plan.md) §9.5–§9.7。嵌入服务遇到 429 时，
建索引路径会按 `Retry-After` / 指数退避耐心等待限流窗口恢复，检索路径快速失败。

服务模式（PostgreSQL + Redis + 真实 Milvus 3.0）已用真实模型跑完整评测，得分与个人模式一致，见
[`tools/milvus/README.md`](tools/milvus/README.md)。可选开关：`RETRIEVAL_QUERY_REWRITE_MODE=translate`（中文问题先译成英文
再检索，四组得分不降、约 +1–2 分，每个中文请求多一次 LLM 调用，默认关）、`CHUNK_SCOPE_ENABLED`（嵌入文本加类/函数作用域链，
本基准下变差，默认关）。
完整数据与方法见 [`../docs/rust-rewrite-plan.md`](../docs/rust-rewrite-plan.md) §9、
[`crates/oce-perf/BASELINE.md`](crates/oce-perf/BASELINE.md) 与 [`tools/realmodel/quality-experiments.md`](tools/realmodel/quality-experiments.md)。
