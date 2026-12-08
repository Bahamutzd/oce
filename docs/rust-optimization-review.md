# codex 速度与内存优化审阅（2026-12-08）

审阅对象：`rust/rewrite` @ `6f1e356`（openidea 实测之后、malloc_trim 之前）。审阅方式：`codex exec -s read-only`
（gpt-6.1-sol，xhigh），只读分析、不改代码；提示词给出了 `docs/rust-rewrite-plan.md` §8–§9、`oce-perf/BASELINE.md`
与 openidea 实测数据作为背景，要求给出代码证据、量化估算、风险与验证方法。以下为原文（仅把链接改为相对路径）。
其中「分配器留存」一项已在提示词里排除：随后由 `oce-alloc`（Linux glibc 下定期 `malloc_trim`）解决。

**实施情况（opt3，2026-12-08）**：下文「前八优先级」1–8 项已全部实现（5 个子 agent 并行，主会话集成），A/B 结果见
`rust-rewrite-plan.md` §9.6；9–11 项（启动加载、历史 blob 回收、查询 single-flight）未做，转入第二轮审阅
[`rust-optimization-review-2.md`](rust-optimization-review-2.md)。

---

**审查结论**
当前仍有优化空间，但不能据此承诺再把整个建索引或检索链路提速数倍。更值得优先处理的是：**重复的数据表示与拷贝、SQLite 连接级缓存预算、仍占写锁的索引读取阶段，以及服务模式没有充分利用已有批量能力。** 并发请求合并扫描仍是较大的检索吞吐方向，但实现成本和正确性风险明显更高。

已先读 `rust-rewrite-plan.md` §8–§9 和 `oce-perf/BASELINE.md`，并与当前代码核对。没有把已完成的 SIMD、int8 粗排、批量写库、查询 LRU、两组同步嵌入并发、冗余符号索引删除重新列为机会；也不重复已否决的分配器方案、加载流水线、f16 和正文回库读取方案。

以下区分“代码确认仍存在的成本”和“收益估算”。**除基线数据及按数据结构计算的字节数外，收益均需实测验证，不能相加。** 本次没有修改、创建、删除文件，没有提交，也没有运行会产生构建产物、索引库或报告的测试、基准。检查结束时工作区仍干净。

**具体机会**

### 1. SQLite 页缓存按连接放大，且向量库加载后仍保留写入期预算

**问题与证据：** [conn.rs:109](../oce-rs/crates/oce-store/src/conn.rs:109) 的每次 `begin()` 都设置 `PRAGMA cache_size = -65536`，这是**每个连接约 64 MiB**，不是整个池共享 64 MiB。[oce-db/lib.rs:101](../oce-rs/crates/oce-db/src/lib.rs:101) 保留多个 SQLite 连接，默认池大小为 5。向量库另有一个独立连接，[embedded.rs:258](../oce-rs/crates/oce-vector/src/embedded.rs:258) 同样设置 64 MiB，并在启动时读取全部向量。

因此，五个元数据库连接全部经过写事务、缓存充分变热时，加向量库连接，配置预算可达 **384 MiB**。这不是实际分配量，但说明不能把它当作“总共只用了 64 MiB”。向量检索已经完全走内存表，向量库加载完成后，其 SQLite 页缓存对普通检索基本没有作用。

**方案：** 区分批量写入期与只读运行期的缓存预算。优先试验向量库加载完成后的低预算，例如 8–16 MiB；元数据库进一步区分单写连接和只读连接，避免所有连接都永久升级为 64 MiB。不能只设置一次小预算，因为当前 `begin()` 会再次覆盖它。

**预期收益：** 若向量库缓存已接近预算，仅这一处的活跃缓存空间就可能减少 **48–56 MiB**。元数据库若另有两个热连接从 64 MiB 降至 16 MiB，理论上再减少 96 MiB。实际目标可先定为减少 **几十 MiB**，是否超过 100 MiB 取决于连接缓存实占，**需实测验证**。不能把建完索引与重启后的全部差额归因于它。

**风险：** 不改变排序、分数或持久性，跨平台可行。写入期间过早缩小缓存可能增加换页、写放大和 checkpoint 成本，因此不建议直接全局下调。

**验证：** 按 `fake-index-memory.sh` 的“建索引后、重启后、检索后”三个观测点比较服务进程 RSS，并同时比较索引 CPU、墙钟和写入量。最好补充每连接 SQLite cache 使用量，区分“预算”和“实际使用”。该脚本有目录清理及进程操作，本次未运行。

### 2. `added_blobs` 的 pending 检查仍是全库负条件查询

**问题与证据：** [retrieval_service.rs:219](../oce-rs/crates/oce-app/src/retrieval_service.rs:219) 对每个个人模式 `added` 请求执行 `pending_among()`。其 SQL 在 [lookup.rs:145](../oce-rs/crates/oce-store/src/lookup.rs:145)：

```sql
SELECT blob_name FROM blobs WHERE status NOT IN ('ready', 'error')
```

这里没有按当前请求限制范围，而是先读取全库所有非 ready/error 行，再求交。[初始化 schema:15](../oce-rs/crates/oce-db/migrations/sqlite/0001_init.sql:15) 只有单列 `status` 索引，没有与这个谓词匹配的部分覆盖索引。代码注释所说“只扫非 ready/error 的行”，不能替代查询计划证据；**当前是否执行全表扫描，需要 `EXPLAIN QUERY PLAN` 确认**。

**方案：** 优先验证一个与现有谓词完全相同的部分索引：索引键为 `blob_name`，条件保持 `status NOT IN ('ready','error')`。这样全库 ready 时，目标索引为空；有 pending 时，只枚举该集合。不要直接改成 `status='pending'`，否则会改变当前“未知状态也按 pending 检查”的行为。

**预期收益：** 成本由全库规模相关变为主要与非就绪集合规模相关。对当前约 9000 blob，建议把 **0–3 ms/请求** 作为待验证量级，而不是声称能消除全部 7–15 ms 差距；长期积累多个仓库后价值更大。

**风险：** 不改变检索结果；索引会增加 pending 插入、ready 状态切换时的维护成本。SQLite、PG 都支持部分索引，但迁移和查询计划需分别验证。这里只是迁移建议，没有执行 DDL。

**验证：** 在隔离库比较“全部 ready、少量 pending、大量 pending”三种状态的查询计划和耗时，再跑 `oce-perf search` 的 added/checkpoint 对照。该查询不在 pipeline 审计中，不能只观察 `dense_ms`。

### 3. HTTP 成功路径把全部字符串复制了一次，可保留错误契约而消除

**问题与证据：** [errors.rs:179](../oce-rs/crates/oce-server/src/errors.rs:179) 的 `ApiJson::from_request()` 先将完整请求体解析为 `Value`，随后：

```rust
let parsed: T = serde_path_to_error::deserialize(&value)
```

从 `&Value` 构造拥有所有权的 DTO，意味着 `content`、路径、9000 个 blob 名等字符串重新分配、复制。成功路径一度同时持有原始 `Bytes`、完整 JSON DOM 和 DTO。

**方案：** 仍先构造 `Value`，但成功路径**消费这个 `Value`**进行带路径的反序列化，让字符串所有权移动进 DTO；只有类型错误时，再从保留的原始 body 重建用于错误映射的 DOM。这比直接改成 raw JSON → DTO 更稳妥，因为后者可能改变重复字段等输入行为。

**预期收益：** 9000 个 64 字节名字，仅字符串和 `String` 元数据的一份副本就约 **0.8 MB/请求**；8 并发可减少约 6 MB 的瞬时数据及大量小分配。上传 82 MB 文本时，累计少复制约一份文本。延迟先按 **亚毫秒至低个位毫秒**验证，不承诺改变 130 秒级索引的主要瓶颈。

**风险：** 检索内容、排序和分数不变；重点风险是 422 契约，包括 `loc`、`input`、缺失字段、null、重复键和敏感字段脱敏。跨平台，无须 unsafe。

**验证：** 跑现有 `oce-server/tests/api.rs`，重点检查错误映射、null/lax 输入、大于 2 MB 请求和敏感字段测试；用真实 HTTP 的 9000 名 added 请求及批量上传测 CPU/RSS。**`oce-perf` 不经过这个 extractor，无法验证此项收益。**

### 4. Scope 关闭时，仍然先计算作用域再丢弃

**问题与证据：** [router.rs:52](../oce-rs/crates/oce-chunk/src/router.rs:52) 先调用各 chunker，随后在 `scope_enabled=false` 时逐块执行 `chunk.scope = None`。此前 [cast.rs:156](../oce-rs/crates/oce-chunk/src/cast.rs:156) 已为每块调用 `scope_chain()`，进行 AST 定位、向上遍历及签名字符串分配。

Markdown 更明显：[markdown.rs:103](../oce-rs/crates/oce-chunk/src/markdown.rs:103) 再扫描一次标题；[markdown.rs:121](../oce-rs/crates/oce-chunk/src/markdown.rs:121) 的 `heading_path()` 对每个块从标题列表开头重建标题栈。

**方案：** 把“是否生成 scope”传入具体 chunker，在关闭时跳过计算，而不是计算后清空；开启时也可复用标题扫描结果，并以顺序遍历维护标题栈。

**预期收益：** 至少消除每个 AST/Markdown chunk 的无用计算与临时分配。先把 **`idx.chunk_cpu` 降低 5–10%**作为试验目标；例如该阶段当前若为 30 秒，则对应约 1.5–3 秒，不能据此推导整个索引降低 10%。**需实测验证。**

**风险：** 默认关闭模式可做到输出逐字段完全相同。开启模式必须保持原 scope 文本和切块边界，不能因优化顺便改作用域语义。跨平台，成本低。

**验证：** `oce-perf index` 比较 `idx.chunk_cpu`，同时跑 `parallel_matches_serial`、`router_invariants` 和 scope 开关测试；对同一语料比较完整 chunk 列表、hash、行号和 scope，而不仅比较 chunk 数。

### 5. 索引的两个纯读取阶段仍占 SQLite 写锁，且存在可避免的回读

**问题与证据：** [indexing.rs:337](../oce-rs/crates/oce-app/src/indexing.rs:337) 的 `chunk_pending()` 和 [indexing.rs:475](../oce-rs/crates/oce-app/src/indexing.rs:475) 的 `embed_chunks()` 都为读取调用 `uow_factory.begin()`；[conn.rs:120](../oce-rs/crates/oce-store/src/conn.rs:120) 将其变成 `BEGIN IMMEDIATE`。因此读取 blob、staging、chunk 正文时仍与真正的元数据库写入排队。

此外，新切出的 chunk 刚经 `write_chunked()` 落库，就在 `find_pending_for_blobs()` 中重新 JOIN、读出正文并重新分配。增量上传还有一个低成本切入口：[retrieval_service.rs:312](../oce-rs/crates/oce-app/src/retrieval_service.rs:312) 已拿到 `pending`，同步分支却调用 `embed_sync(&names)`，对全部已 ready 的重复上传仍进入一次检查流程。

**方案：** 分三步做，避免一次改大：同步分支只处理 `pending`；索引纯读取使用只读事务/连接；最后才考虑把已提交的新 chunk 携带到嵌入阶段，仅对恢复任务回库读取。

**预期收益：** 重复上传可直接消除不必要的同步 pending 检查及其写锁获取。首次索引主要减少短事务排队和约一遍 chunk 正文回读，不减少必须执行的符号、chunk、向量写入。对 130–146 秒全流程，先按 **0–5%，约 0–7 秒**的探索范围看待；高上传并发时可能更有价值，**需实测验证**。

**风险：** 多次读取应保留一致快照，不能简单拆成互不一致的 autocommit 查询；携带内存结果也不能绕过删除、跨实例状态变化和恢复语义。必须保留“向量写成功后才 ready”。

**验证：** `oce-perf index --concurrency 1/4/8` 比较 `idx.chunk_read`、`idx.embed_read`、`idx.cw_begin` 和总耗时；另测全量重复上传。跑现有 indexing 并发测试，特别是失败不能覆盖 ready、同进程去重和并发状态不回退。

### 6. 嵌入调度存在两类问题：服务模式批次太小，实际 HTTP 并发又可能过大

**问题与证据：** [worker.rs:122](../oce-rs/crates/oce-app/src/worker.rs:122) 每次只调用 `embed_pending(&[blob_name], false)`。这使已有的跨 blob 批量 SQL、rayon 文件并行和路径批量嵌入，在服务模式下大幅退化。Redis 还在 [redis_queue.rs:84](../oce-rs/crates/oce-queue/src/redis_queue.rs:84) 为每次 dequeue 新建独占连接。

另一方面，[indexing.rs:506](../oce-rs/crates/oce-app/src/indexing.rs:506) 有一层 `buffered(C)`，每个调用进入 provider 后，[embedder.rs:209](../oce-rs/crates/oce-providers/src/embedder.rs:209) 又有一层 `buffered(C)`。因此 `max_concurrency=4` **不是进程级最多四个 HTTP 请求**；当外层各批又拆成足够多小批时，单管线可以接近 16 个，再叠加路径嵌入、同步双组和多个上传请求。

**方案：** worker 有界微批处理多个已可靠移入 processing 的 blob；按文件数、chunk/字节预算控制批量，逐 blob 保持 ack/retry 语义。HTTP 并发在 provider 实例处统一限制，并为检索查询保留容量。复用每个消费者的阻塞 dequeue 连接。另可用带批号的无序完成消除 `buffered` 的队头阻塞，但内存和提交顺序必须有界。

**预期收益：** openidea 约 7385 个路径，单文件 worker 最坏对应约 7385 次路径嵌入调用；按 16/32 条批量理论上可降至约 **462/231 次**，chunk 请求也能减少小尾批。这是请求次数收益，不是总索引提速倍数。无 TPM 瓶颈、固定请求开销明显时，服务模式可把 **10–30%**作为验证目标；TPM 已饱和时可能主要改善重试和稳定性。个人模式假模型基准收益可能很小。

**风险：** 统一限并发在不限流服务上也可能变慢，需要重新调参，不能只加 semaphore 后宣称优化完成。合批失败不能扩大某个坏文件影响的范围；必须保留逐 blob 重试、取消恢复和 ready 语义。批次改变后还需确认供应商是否具有批次相关的数值差异。

**验证：** `oce-perf` 只能验证本地流水线，不能验证 provider HTTP 并发或 Redis worker。需要用现有 provider mock 统计真实在途 HTTP 数、请求数、429 和乱序完成；再用 `tools/milvus/run-e2e.sh` 做服务模式端到端对照。该脚本涉及清库，本次未运行。

### 7. Provider 与 Milvus 的 JSON DOM、文本和向量中间态可以无损减少

**问题与证据：** [embedder.rs:185](../oce-rs/crates/oce-providers/src/embedder.rs:185) 同时持有分段后的 `groups` 和克隆出的 `segments`；[embedder.rs:240](../oce-rs/crates/oce-providers/src/embedder.rs:240) 对所有短文本也先构造 `Vec<char>`；单段结果在 `pool_vectors()` 再克隆向量。

响应在 [embedder.rs:323](../oce-rs/crates/oce-providers/src/embedder.rs:323) 先解析完整 `Value`，再抽取到 `Vec<f32>`。Milvus 写入在 [milvus.rs:428](../oce-rs/crates/oce-vector/src/milvus.rs:428) 将每个向量元素包装成 `Value`，随后再构造请求 body。

**方案：** 分段保留文本范围/长度，避免两套完整字符串；短输入避免构造 `Vec<char>`；单段结果移动而不是克隆。请求使用借用型 `Serialize` 结构，响应使用精简类型。必要时保留自定义数值转换，严格保持当前 `f64 → f32` 语义。

**预期收益：** 以常见 64 位布局下 `Value` 约 32 字节估算，512×1024 个向量元素构成的 DOM，仅元素数组就约 **16 MiB**，而 f32 原向量约 2 MiB；可消除的是较大瞬时中间态，不是常驻向量内存。Provider 每 32 条响应同样约为 1 MiB DOM 对 128 KiB f32。实际布局和峰值需确认；网络受限时墙钟收益可能接近零。

**风险：** 不能悄悄改变浮点解析、异常响应处理、缺失 index 回退、向量排序、维度检查和 Milvus 字段截断。无须 unsafe，跨平台。

**验证：** 跑 `oce-providers` 的批量、长文本池化、乱序 index、维度错误和 usage 测试；固定响应逐元素比较 `f32::to_bits()`。Milvus 用现有集成测试及服务模式压测验证，`oce-perf` 的注入 embedder 不覆盖这些 JSON 成本。

### 8. 跨请求共享扫描仍未实现，但必须保留每个请求原有粗排语义

**问题与证据：** [embedded.rs:436](../oce-rs/crates/oce-vector/src/embedded.rs:436) 每次请求独立建立 scope 并进入扫描；[kernel.rs:455](../oce-rs/crates/oce-vector/src/kernel.rs:455) 只合并一次调用中的查询。并发八请求仍重复读取同一份 int8 表八遍。这项确实仍未完成，不是新增发现。

**方案：** 首版只合并**相同 scope、相同 top-k 和阈值**的已排队请求，低并发直接执行，不强制增加等待窗口；后续再支持逐请求位图。每个查询仍使用原有粗排容量、阈值、同分主键排序和 f32 点积。

尤其不能简单“统一用最大 top-k 扫一次”：当前 [kernel.rs:490](../oce-rs/crates/oce-vector/src/kernel.rs:490) 的粗排容量由 `max(10*k,100)` 决定，扩大它可能改变近似召回集合。

**预期收益：** 内存读取最多可从八遍降至一遍，但点积和候选维护仍接近八份，所以**不是八倍吞吐**。对当前 8 并发约 75 qps，可先设 **1.3–2 倍、约 95–150 qps**的原型目标；是否达到取决于真实带宽占比、批次形成率及其它阶段。单请求 p50 不应期待显著下降。

**风险：** 成本高。scope 隔离、取消、调度公平、写入一致性、读锁持有时间都需要设计；不能用全局 top-k 后过滤代替逐请求 scope。也不能改成浮点归约顺序不同的矩阵内核却声称分数不变。

**验证：** `vector_bench` 测并发及批量扫描，再跑 openidea 的 1/2/4/8 核、1/2/4/8 并发矩阵。与逐请求旧实现比较完整候选、排序及分数位模式，并覆盖不同 scope、同分、阈值边界和并发删除。

### 9. 启动加载可试验“单阻塞任务内完成 SQLite 迭代和装表”，不是重做已否决的流水线

**问题与证据：** [embedded.rs:362](../oce-rs/crates/oce-vector/src/embedded.rs:362) 按页 `fetch_all()` 产生 `SqliteRow`，再逐行构造字符串和 `PreparedRow`。[embedded.rs:303](../oce-rs/crates/oce-vector/src/embedded.rs:303) 分配并归一化 f32，[table.rs:135](../oce-rs/crates/oce-vector/src/table.rs:135) 分配 int8，最后 [table.rs:236](../oce-rs/crates/oce-vector/src/table.rs:236) 又复制到分段存储。

当前已经避免了按列名查找和一次原始 BLOB 克隆，这里不能再算一次收益。

**方案：** 先做小原型：通过安全的同步 SQLite API，在一个 `spawn_blocking` 内完成只读迭代、解码和装表，避免逐行跨异步驱动边界及通用行表示。继续使用现有归一化、量化算法。必要时再增加安全的直接追加接口，减少临时行向量分配；不建议立即引入完整二进制快照协议。

**预期收益：** 单凭代码不能给可靠倍数。若驱动桥接、行表示及相关分配占当前 7 秒的 30%，其中消除三分之二，则约节省 **1.4 秒**；这只是条件估算。可把 **15–30%**作为原型验收目标，达不到就不继续。不能承诺 7 秒降至 1 秒。

**风险：** 可能新增依赖，需处理与 sqlx 的 SQLite 链接版本兼容；必须保持一致快照、维度不符跳过行为和相同浮点运算路径。safe API 可跨平台，无须自行写 unsafe。若剖析显示主要是底层读取而非桥接，收益会小。

**验证：** 复用相同隔离索引，比较 `oce-perf search --reuse-index` 输出的 `env_build_ms`，并用 `vector_bench` 的 `load_ms` 交叉验证；分别测暖页缓存和冷启动，记录峰值。加载后与原实现逐查询比较结果，不能只比较行数。

### 10. 删除向量后，历史 blob 名称和倒排槽位永久留存

**问题与证据：** [table.rs:161](../oce-rs/crates/oce-vector/src/table.rs:161) 明确规定 blob id 不回收；[table.rs:248](../oce-rs/crates/oce-vector/src/table.rs:248) 删除行后，没有删除 `blob_index`、`blob_names` 或历史 `blob_rows` 槽位。内容寻址使文件每次修改都产生新 blob，长期运行中这些历史元数据会持续增加。

**方案：** 先回收空 blob 的名称、哈希索引及倒排容量；如需回收 id 槽位，必须重构 scope 解析与扫描的版本关系，不能直接复用编号。另一种做法是 GC 后在受控边界压缩并切换代际。

**预期收益：** 对刚建立的 openidea 索引基本没有收益，**不能解释当前 453 MB**。按两个表都出现该 blob、常见 64 位布局估算，每个历史 blob 累计可能约 200–400 字节；10 万个已删除版本约 **20–40 MB**，100 万个约 200–400 MB，需用实际结构容量确认。

**风险：** 当前不回收正是为了保护“先解析 blob id、稍后扫描”的调用。直接复用 id 可能让旧 scope 命中新 blob，是正确性风险，不是简单内存清理。

**验证：** 现有 `random_ops_match_naive_model`、跨分段删除、并发读写测试作为基础；另外需要长期“更新 → 删除旧 blob → 保持活跃行数固定”的压力测试，观察元数据容量和内存是否趋于稳定。现有 `oce-perf` 一次性建索引不能覆盖此问题。

### 11. 查询 LRU 已有，但缓存未命中的同查询没有进程级 single-flight

**问题与证据：** [embedder.rs:386](../oce-rs/crates/oce-providers/src/embedder.rs:386) 查缓存后释放锁、发网络请求，成功后才写回。多个请求同时首次查询同一文本时会分别调用模型。[pipeline.rs:213](../oce-rs/crates/oce-retrieval/src/pipeline.rs:213) 的 `EmbedCache` 每请求重新创建，只能合并请求内部重复调用。

**方案：** 在 provider 实例上增加有界的 in-flight 表，同一个 key 的并发 miss 共享一次请求，失败不进入 LRU，正确处理 leader 取消和 reload。

**预期收益：** 八个并发相同冷查询可将模型调用从八次降至一次；但每个请求本来就在并发等待，所以**不是延迟降低八倍**。主要减少上游负载、限流和缓存冷启动争抢，对不同查询或已命中缓存的场景几乎无收益。

**风险：** 对确定性模型可保持相同向量；若供应商输出非确定，同批请求改为共享同一结果属于行为变化，需要明确。usage 应按实际调用记录，不能给每个等待者重复计费。

**验证：** 扩展现有 provider 缓存测试，用并发相同查询验证实际 HTTP 调用数为 1，并覆盖失败、取消、reload。`oce-perf` 的进程内假模型不经过这个缓存，不能用于证明网络收益。

**验证口径**
建议后续实施时先固定以下口径，避免把环境抖动或测试工具成本误判成优化效果：

- 同时段交替 A/B，至少三组取中位数；覆盖 openidea 和小库，不能只用复制语料。继续把宿主机节流尾巴排除在代码归因之外。
- `idx.*` 是可重叠的墙钟累计，不能相加当作关键路径；小优化同时观察进程 CPU 和总墙钟。
- [oce-perf/main.rs:493](../oce-rs/crates/oce-perf/src/main.rs:493) 在计时开始后克隆整个 `added` 列表，再调用应用服务。因此 added/checkpoint 差值包含测试调用方构造 `Vec<String>` 的成本；真实 HTTP 则有另一套 JSON 成本。两者必须分开解释。
- 内存测量优先看真实服务进程。`oce-perf` 自身会持有语料和批次副本，不能把全部 RSS 当成生产服务常驻。
- 不改变结果的改动，使用固定向量和固定 rerank 响应比较完整结果；同机器、同 SIMD 路径下比较分数位模式。真实模型评分只作为额外交叉验证，不能用“平均得分差不多”替代精度契约。

现有矩阵入口可复用以下形式，**这里只列未来验证方法，未执行**。这些脚本会创建、删除测试目录，必须先确认隔离路径；服务模式脚本还可能清库。

```bash
cd oce-rs
bash tools/baseline/run-scaling-ab.sh \
  /data/oce-bench/results/review-opt-ab 3 \
  base=/path/to/base/oce-perf \
  candidate=/path/to/candidate/oce-perf \
  --data-root /data/oce-bench/review-opt-isolated-data \
  --limits "ts:0 ts:0-1 ts:0-3 ts:0-7" \
  --corpora "flask cc-switch openidea" \
  --conc "1 2 4 8"
```

HTTP 成本用现有 baseline/concurrency 压测链路测；服务模式调度用 Milvus E2E 链路测；启动加载单独读取 `env_build_ms`，不要混入后续建 checkpoint 和检索的耗时。

**前八优先级**
按“当前证据下的收益/成本”排序，而非按理想峰值收益排序。服务模式占主要负载时，第 6 项应前移。

| 排名 | 建议 | 主要收益 | 成本与判断 |
|---|---|---|---|
| 1 | 第 3 项：消费 HTTP `Value`，消除成功路径字符串复制 | 每个大 added 请求少约 0.8 MB 数据及大量分配；上传少一份文本复制 | 低到中，成本确定，重点守住 422 契约 |
| 2 | 第 4 项：scope 关闭时不计算作用域 | 减少切块 CPU 和临时分配 | 低，默认模式容易逐字段证明等价 |
| 3 | 第 1 项：区分 SQLite 写入期与运行期缓存预算 | 有望减少几十 MiB 活跃缓存 | 中，最值得先测的无损内存方向 |
| 4 | 第 2 项：验证并优化 pending 负条件查询 | 降低 added 路径的全库规模相关成本 | 低到中，先拿查询计划，收益不能归满 7–15 ms |
| 5 | 第 5 项：只处理 pending，并移出索引纯读取写锁 | 改善增量上传及索引并发，减少重复回读 | 中，先做前两步，再决定是否携带 chunk |
| 6 | 第 6 项：服务模式微批与统一 HTTP 并发调度 | 显著减少小请求、连接创建和限流放大 | 中到高；服务模式价值明显，需守住逐 blob 失败语义 |
| 7 | 第 7 项：减少 Provider/Milvus JSON 与文本中间态 | 降低请求期峰值和序列化 CPU | 中，先移动所有权，再做类型化序列化 |
| 8 | 第 8 项：相同 scope 请求合并扫描 | 最大的剩余本地检索吞吐空间之一 | 高；先做受限原型，以约 1.3–2 倍吞吐目标验收，不承诺八倍 |

启动加载原型排在这八项之后：当前约 7 秒虽有成本，但已有剖析没有单一热点，继续投入应由原型数据决定。历史 blob 回收和 single-flight 分别针对长期运行、重复冷查询，值得做，但不是当前一次性 openidea 测量的主要解释。