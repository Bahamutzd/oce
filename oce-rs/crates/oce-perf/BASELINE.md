# oce-perf 基线与热点分析

测量环境：8 核测试机（x86_64，16G，ext4），release + debug 符号；SQLite 文件库 + 嵌入式向量库（1024 维）；
进程内零延迟确定性 embedder（特征哈希，`oce-fake-model::embed`），rerank / LLM / 意图 provider / 改写全部关闭，
即只测我们自己的代码。测量前机器空闲（`load average` 0.6，见 `/data/oce-bench/results/perf/load*.txt`）；
首次跑 cc-switch 索引时（36s）与之后重跑（25.6s）差异明显，说明单次测量有 ±30% 抖动，对比优化效果请至少跑 3 次。

原始结果：测试机 `/data/oce-bench/results/perf/`（各 `*.json`），剖析数据与文本报告在 `.../perf/prof/`
（`index.svg` 为索引火焰图；`search.data`/`index.data` 为 perf 原始数据，`*-flat.txt`、`*-children.txt` 为文本报告，
副本在 `.../perf/txt/`）。

## 复现

```bash
# 构建（带符号）
CARGO_PROFILE_RELEASE_DEBUG=true CARGO_PROFILE_RELEASE_STRIP=false cargo build --release -p oce-perf
# 索引 / 检索
oce-perf index  --repo /data/oce-bench/corpora/cc-switch --scale 20 [--batch 20] [--concurrency 1] [--data-dir DIR]
oce-perf search --repo /data/oce-bench/corpora/cc-switch --scale 20 --queries /data/oce-bench/oce-py/bench/datasets/cc-switch-retrieval-benchmark.jsonl \
    --search-concurrency 8 --iterations 3 [--data-dir DIR --reuse-index]
```

stdout 是一行 JSON；`index.stages` 是 `idx.*` span 的**墙钟累计**（跨并发任务求和，可超过总耗时）。
检索输出 `added`（added_blobs 声明工作集）与 `checkpoint` 两种方式各一组；`audit_stage_mean_ms` 来自
`RetrievalAudit`（整毫秒，亚毫秒阶段会被截成 0；按全部请求数求均值）。

语料口径：`--scale 20` = 20 份拷贝（路径加 `copyK/`，内容追加一行注释使 blob 名不同）共 20600 个 blob。
chunk 按内容寻址去重（注释行落在同一个 chunk 里的会各自成新 chunk，其余共享），所以
**chunk 行 26058，而向量行（blob-chunk 关联）= 165270**（检索实际扫描的规模，向量库文件 1.2 GB，符号行 50.7 万）。

## 基线：索引（batch=20，个人模式同步嵌入）

| 场景 | 文件 | chunk（去重） | 向量行 | 耗时 s | files/s | chunks/s |
|---|---|---|---|---|---|---|
| flask，并发 1 | 226 | 559 | - | 1.85 | 122 | 302 |
| cc-switch，并发 1 | 1030 | 8227 | - | 25.6（首次 36.1） | 40 | 321 |
| cc-switch，并发 4 | 1030 | 8227 | - | 16.4 | 63 | 502 |
| cc-switch scale 20，并发 1 | 20600 | 26058 | 165270 | 727.6 | 28.3 | 36（向量行 227/s） |

注意并发 4 只快 1.5 倍：向量库 `write_gate` 与 SQLite 单写者把并发串行化了（并发 4 时 `idx.upsert` 累计 24.7s、
`idx.chunk_write` 累计 15.6s，都是在排队）。

### 索引阶段耗时分解（`idx.*` 墙钟累计，ms；并发 1 时可直接看占比）

| 阶段 | flask | cc-switch | cc-switch scale20（727.6s） | scale20 占比 |
|---|---|---|---|---|
| idx.ingest（元数据+staging 写入） | 90 | 713 | 22230 | 3.1% |
| idx.chunk_read（读 pending + staging） | 189 | 195 | 5909 | 0.8% |
| idx.chunk_cpu（tree-sitter 切块，含 spawn_blocking 排队） | 337 | 5159 | 98415 | 13.5% |
| idx.chunk_write（chunk/blob_chunks/符号写 SQL + `extract_symbols`） | 476 | 9876 | **380349** | **52.3%** |
| idx.embed_read | 15 | 266 | 6054 | 0.8% |
| idx.embed（嵌入，进程内 hash） | 93 | 793 | 14147 | 1.9% |
| idx.upsert（向量库写 SQLite + 内存表） | 366 | 5860 | **138691** | **19.1%** |
| idx.mark_ready | 91 | 1220 | 15705 | 2.2% |
| idx.paths（路径向量写） | 106 | 1156 | 29045 | 4.0% |

结论：真实嵌入服务不在这里，剩下的全是本地开销；**chunk_write + upsert 合计 71%，切块 13.5%**。

### 索引 CPU 剖析（scale 3，3090 文件，131.8s 墙钟，`perf -F 199 --call-graph dwarf`）

总 CPU 样本 31.0s / 131.8s 墙钟 ≈ **23% 单核**：进程大部分时间在等（串行 await 链 + SQLite 写 I/O/锁），不是 CPU 瓶颈。
CPU 内的占比（inclusive，`index-children.txt`）：

| 符号 | inclusive |
|---|---|
| `sqlite3_step`（全部 SQLite 执行） | 32.2% |
| `ts_parser_parse`（tree-sitter 解析，`oce_chunk::parsers::parse` 21.0%） | 19.3% |
| `pwrite`/`unixWrite`（SQLite 写盘；含 WAL 提交 7%、checkpoint 4.7%） | 13.0% |
| `BtreeInsert` / 索引 `BtreeIndexMoveto` | 11.1% / 6.8% |
| regex `BoundedBacktracker::search`（self 7.3%，来自 `extract_symbols`，在 async 线程内同步执行） | 7.6% |
| malloc/free 合计 | ≈ 12% |
| `compress256`（sha256：chunk_id/content_hash/blob_name） | 2.2% |
| `oce_fake_model::embed`（基准里替身，不计） | ≈ 2.6% |

## 基线：检索（评测题 100 条 × 迭代，工作集 = 全部 blob）

延迟单位 ms。`added` = added_blobs 传全部 blob 名；`checkpoint` = 先 `checkpoint()` 再用 token。
“审计合计”= `RetrievalAudit.total_ms`，不含 scope 解析、blob 状态查询、格式化。

| 语料 / 并发 | 方式 | p50 | p95 | p99 | max | qps | 审计合计 | dense | exact | fuse | intent |
|---|---|---|---|---|---|---|---|---|---|---|---|
| flask(226) c1 | added | 5.6 | 75.0 | 77.8 | 82.1 | 61 | 8.8 | 6.0 | 1.9 | 0.5 | 0.7 |
| flask c1 | checkpoint | 4.4 | 73.0 | 76.7 | 81.3 | 75 | 9.6 | 6.7 | 1.6 | 0.3 | 0 |
| flask c8 | added | 81.8 | 101.2 | 190.0 | 201.9 | 130 | 32.0 | 18.8 | 11.3 | 3.4 | 1.3 |
| flask c8 | checkpoint | 16.2 | 90.5 | 94.4 | 99.5 | 187 | 21.1 | 13.9 | 5.8 | 1.8 | 1.6 |
| cc-switch(1030) c1 | added | 74.2 | 94.8 | 100.0 | 170.4 | 18.3 | 35.7 | 31.8 | 3.8 | 1.8 | 0.7 |
| cc-switch c1 | checkpoint | 18.2 | 89.2 | 94.3 | 172.0 | 23.4 | 32.5 | 27.9 | 3.3 | 2.2 | 0.4 |
| cc-switch c8 | added | 211.9 | 393.2 | 487.4 | 580.3 | 32.6 | 103.3 | 84.6 | 22.8 | 8.8 | 1.7 |
| cc-switch c8 | checkpoint | 178.9 | 299.8 | 389.7 | 477.5 | 47.6 | 105.8 | 92.3 | 13.6 | 8.6 | 1.2 |
| **cc-switch ×20 (165k 向量行)** c1 | added | **1501** | 1998 | 2391 | 3895 | 0.7 | 619 | 590 | 0（超 `exact_max_scope_blobs` 被跳过） | 11.4 | 5.4 |
| cc-switch ×20 c1 | checkpoint | **804** | 999 | 1099 | 1286 | 1.2 | 641 | 618 | 0 | 7.9 | 3.1 |
| cc-switch ×20 c8 | added | **5323** | 7103 | 8011 | 9016 | 1.5 | 1125 | 901 | 0 | 205 | 4.6 |
| cc-switch ×20 c8 | checkpoint | **2391** | 3222 | 3602 | 3795 | 3.2 | 1220 | 1147 | 0 | 46.5 | 2.3 |

观察：
1. 检索是**“全量暴力扫描”**，延迟随向量行数线性增长，并发 8 几乎没有吞吐收益（×20 时 qps 0.7→1.5 / 1.2→3.2），
   因为每个请求内部又用 rayon 铺满所有核（8 个请求各开 8 路并行，互相抢核 + 锁争用）。
2. `added` 比 `checkpoint` 慢：c1 下 ×20 慢约 700ms，cc-switch 慢约 56ms —— 额外成本在审计之外：
   对 2 万个 blob 名做 `blob_statuses`（分批 IN 查询）+ 排序去重 + 每请求 `to_vec`。
3. checkpoint 路径也有约 160ms（×20）在审计之外：`chain_members` 读全部成员行进 `BTreeSet<String>` + 排序去重 + 格式化。
4. flask 小库 p95≈75ms 而 p50≈5ms，说明有一小部分题目（疑似命中路径通道/精确通道）触发了慢路径，值得单独定位（审计里看不出来）。

### 检索 CPU 剖析（×20，并发 4，200 请求，`perf -F 499 --call-graph dwarf`，`search-children.txt`）

| 符号 | self | inclusive |
|---|---|---|
| `oce_vector::embedded::dot`（点积） | **25.6%** | 26.2% |
| 候选集合构造：`HashSet<&String>::iter` + flatten/filter_map（`top_k` 里按 blob 取行 id） | 6.0% + 1.2% | 10.1% |
| `memcmp`（HashMap<String,_> 键比较） | 6.8% | 7.0% |
| SipHash（`DefaultHasher` 对 String 键哈希） | 5.0% | 5.1% |
| rayon `bridge_producer_consumer`（并行调度） | 4.2% | - |
| futex / pthread mutex / lll_lock（rayon 线程争用 + sqlite3 全局 malloc 锁） | ≈ 10%（inclusive 7.5% futex） | - |
| SQLite（`blob_statuses`、`chain_members` 等） | - | 13.7% |
| malloc / malloc_consolidate / `clear_page_erms`（大量 `Vec<String>` 克隆与缺页） | ≈ 6% | - |
| `compress256`（sha256） | 1.2% | - |

## 热点与优化建议（按预期收益排序）

**检索（现在最大的瓶颈：×20 单请求 0.8–1.5s、并发无扩展）**

1. **向量扫描改为紧凑连续存储 + 批量点积（预期 3–10×）**。`Table.rows: HashMap<String, Row{vector: Vec<f32>}>`
   每行一次堆分配，扫描时随机访问、按 String 键哈希；`dot` 占 25.6%，候选构造 + 哈希 + memcmp + 调度 ≈ 25%。
   建议：按 blob 的行范围存成 `Vec<f32>` 连续大数组（行号 = slot）、`by_blob: HashMap<blob, Range/Vec<u32>>`，
   scope 先转成 blob 位图/`Vec<u32>` 行号列表（一次性，不克隆 String）；点积用 `chunks_exact` + 显式 AVX2/AVX-512
   （x86 目标 `target-cpu` 或运行时检测 `std::arch`）一次算多行（分块 4 行共享 query 寄存器）。
2. **量化 / 降维**：f32→int8（每行 scale）或 f16，内存与带宽降 4×/2×，扫描是带宽受限（165k×4KB=680MB，每请求读一遍）。
   int8 粗排取 top 100 → f32 精排 top-k 可保持召回。也可预先把整个库的内存带宽摊到多 query 上（见 5）。
3. **top-k 用定长小顶堆而不是 `Vec<(f32,&String,&Row)>` + `select_nth`**：现在先物化全部候选再选，
   165k 个 24 字节元组 + 排序比较里还有字符串主键比较；改成每线程局部堆再合并，避免全量分配。
4. **并发模型**：每请求内 rayon 铺满全部核，8 并发互相踩（futex/lock 占 ~10%，qps 几乎不增）。
   建议用专用的、容量受限的扫描线程池（或同一请求内按 `num_cpus / in_flight` 动态切分），
   并把 `spawn_blocking` + rayon 嵌套改为单层。
5. **同批 query 合并扫描**：检索 pipeline 里一个请求可能有多路 query（分解/改写/路径），若干 query 共用同一次库扫描
   （一次读内存、算 N 个点积），对多 query 和并发请求都有收益。
6. **scope 开销（审计之外 160–880ms @×20）**：
   - `added_blobs`：`blob_statuses` 对 2 万名字分批 IN 查询每次请求都做；`search_impl` 又 `to_vec + sort + dedup`，
     `EmbeddedVectorStore::search` 再 `to_vec`、再建 `HashSet`。去重/排序/克隆各只留一次（用 `Arc<[String]>`）。
   - checkpoint：`chain_members` 读全部成员进 `BTreeSet<String>`，随后又 `into_iter().collect()` 成 Vec；
     建议按 chain 缓存解析后的成员（`Arc<[String]>`，以 `chain_id + version`/`last_modified` 失效），
     并让向量库直接接受“已排序去重”的 scope。更进一步：向量库内维护 chain→行位图缓存。
7. **exact 通道在大 scope 被跳过**（`exact_max_scope_blobs`），×20 时 exact=0：这是特性不是性能，但意味着
   符号检索 SQL（`symbol_occurrences` 50 万行）在大库上目前没有被测到；优化 exact 前需调高阈值再测。
8. **query embedding 缓存**：真实环境里 embedding 是网络调用（几十~几百 ms），`EmbedCache` 目前只在单个请求内去重。
   建议进程级 LRU（key = model+instruction+query 文本），评测/Agent 常有重复或高度相似查询。本基准用零延迟 embedder，
   所以此项在这里看不出收益，但对真实延迟影响最大。
9. formatter / selector / fuse：×20 时 fuse 在 c8 下 46–205ms（候选列表克隆 + 排序，随并发被 CPU 争用拉高），
   单请求仅 8–11ms；等 1–4 项完成后再看，优先级低。

**索引（×20：727s，28 files/s；进程仅用 ~23% 单核，是串行等待型）**

1. **chunk_write 占 52%（380s）——每 blob 一串 SQL + 同步符号提取**：`chunk_pending` 的写阶段对每个 blob 依次做
   `chunks().save_many`、`blobs().save`（写 blob 行与 blob_chunks）、`save_symbols`（先 DELETE 再批量 INSERT），
   并且 `extract_symbols`（regex `BoundedBacktracker`，CPU 剖析 7.6%）在 async 线程里同步执行。建议：
   - 整批（20 个 blob）合并成：一次 chunk 批量 INSERT、一次 blob_chunks 批量 INSERT、一次符号批量 INSERT（只对
     需要的 blob 先批量 DELETE）；
   - `extract_symbols` 与切块一起放进 `spawn_blocking`（切块线程里算完再回来），不在 runtime 线程跑；
   - 预编译/复用 regex，或把符号提取改成 tree-sitter 节点遍历（已有语法树）。
2. **切块并行度**：现在逐 blob 串行 `spawn_blocking(...).await`（`idx.chunk_cpu` 累计 98s，占 13.5%），一批 20 个 blob 里
   只有 1 个在跑。改为 `join_all` / `FuturesUnordered`（或 rayon `par_iter`）并行切一整批；tree-sitter 约占索引 CPU 的 21%。
   8 核机上预期把这一段缩到 1/6 以内。
3. **向量库 upsert（19%，139s）**：每批 64 个向量一个事务，单连接 `max_connections(1)` + `write_gate` 串行；内存表更新在持有写锁下
   `normalized(&vector)` + 克隆。建议：(a) 多批合并成一次大事务（上限几千行），(b) 向量先做归一化再入库，
   内存表 upsert 在写锁外准备好行数据，(c) 4KB 向量 BLOB 的 `INSERT OR REPLACE` 会触发整行重写，考虑
   向量分表（元数据与向量分开）或追加式文件 + 内存索引，SQLite 只存元数据；(d) 评估 `PRAGMA synchronous=OFF`/更大的
   `wal_autocheckpoint`（checkpoint 占索引 CPU 4.7%，pwrite 13%）。
4. **嵌入流水线与并发**：同步模式下 `embed_chunks` 对一批 blob 内的所有 chunk 串行 `embed → upsert`（每 64 个一批），
   嵌入网络调用期间 SQLite 空转，反之亦然。建议两级流水线：嵌入批次并发（`embedding.max_concurrency`）+ 嵌入与 upsert
   用 channel 重叠；批次大小也可从 64 上调（真实 embedding 服务 batch 可到数百）。本基准嵌入为零延迟，
   因此真实环境这一块会比这里的 1.9% 大得多。
5. **每 blob 的 SQL 往返**：`ingest` 对每个 item 依次 `blobs().get`（1 次）+ `save` + `save_staging`（共 ≥3 次往返，
   重复上传已就绪 blob 时仍有 get+save，×20 重跑 ingest 用时 100–131s，≈ 5–6 ms/blob）。改成：批量
   `get_many` 一次、批量 upsert 一次、批量 staging 一次；已就绪 blob 只做一条批量 `UPDATE last_seen`。
6. **client 并发**：`--concurrency 4` 仅 1.5× —— SQLite 单写者 + 向量库写门串行；先做 1–3 再测并发才有意义。
   此外 `idx.paths`（4%）每批对路径做一次嵌入 + 插入，可并入主嵌入批次。
7. 小项：`mark_ready` 逐 blob `delete_staging`（可改批量 DELETE IN）；`compute_blob_name`/`chunk_id`/`content_hash`
   的 sha256 合计 ~2.2%，可忽略；malloc/free ~12%，批量化后会自然下降，必要时换 mimalloc。

## 对 oce-app 的改动（仅为注入点与计时，默认行为不变）

- `BuildOptions` 新增 `embedder: Option<Arc<dyn Embedder>>`（注入后索引与检索管线都用它，凭据重载不影响它）、
  `metrics_sink: Option<Arc<dyn MetricsSink>>`（注入后视为开启检索审计，基准据此收集 `RetrievalAudit`）。
- `StackDeps` 增加私有字段 `embedder_override`；`IndexingService` 内加 `info_span!("idx.*")`（`Instrument`），不改变行为。

## 检索路径优化（perf-retrieval）

范围：向量扫描之外的整条检索请求路径。A/B：同一台机器上 base（`rust/rewrite`）与 new 的 release 二进制交替背靠背，
每组 3 次取中位数（flask/cc-switch：每次 `--iterations 3`；×20：每次 `--iterations 1`，数据为 `results/perf/data20` 的副本）。
测试机同时有其它 agent 在编译/跑基准（记录的 loadavg 约 2–9），绝对值有噪声，**看同批次的相对值**；
向量扫描本身不在本轮改动内（perf-vector 并行优化中）。延迟单位 ms。

### 改动
1. **工作集解析**：`ChunkLookup` 新增 `pending_among`（SQL 只查 `status NOT IN ('ready','error')` 再在内存与 added 求交，
   不再对 2 万个名字做分批 IN）与 `chain_members_shared`（按 `(chain_id, version)` 缓存 `Arc<[String]>`，版本取自库，多实例安全）。
   `resolve_scope` 改为有序归并；仅 checkpoint 时零拷贝直接共享缓存成员；管线新增 `search_presorted`，不再复制/排序。
   `blob_status` 校验 checkpoint 存在性不再把全部成员读出来。
2. **多查询合并**：`recall_dense` 先并发 embed，再按 top_k 分组用 `SearchStore::search_batch` 一次调用。
3. **精确符号检索大 scope**：scope > 512 时先按标识符查 `(kind, blob)` 在内存中按 scope 过滤并取前 `row_limit` 个 blob，
   再用这些 blob 跑原查询（与原结果等价，已有对照测试）；正文只对最终 top_k 取（原先每个命中行都带出整段 chunk）。
4. **查询向量缓存**：`OpenAIEmbedder::embed_query` 内置 LRU（1024 条，key=模型+维度+trim 后文本）；缓存随实例存活，
   凭据 reload 重建实例即失效。
5. 本机零延迟 embedder 下无收益，真实网络 embedder 下重复查询直接省掉一次调用。

### 数据（base → new，p50 / p95 / p99，qps）
| 语料 / 并发 | 方式 | base | new | 
|---|---|---|---|
| flask c1 | added | 7.0 / 80.6 / 85.0, 45 qps | 3.6 / 70.9 / 75.6, 85 qps |
| flask c1 | checkpoint | 4.4 / 72.5 / 77.8, 73 | 3.5 / 71.4 / 76.7, 89 |
| flask c8 | added | 77.9 / 100 / 111, 143 | 9.7 / 85 / 90, 277 |
| flask c8 | checkpoint | 14.0 / 88 / 92, 203 | 8.6 / 82 / 91, 299 |
| cc-switch c1 | added | 20.0 / 84.8 / 95.5, 25 | 14.0 / 82.0 / 87.9, 31 |
| cc-switch c8 | added | 218 / 384 / 407, 31 | 99 / 202 / 298, 73 |
| cc-switch c8 | checkpoint | 191 / 311 / 409, 42 | 99 / 203 / 302, 74 |
| ×20 c1 | added | 1499 / 2193 / 2392, 0.6 | 695 / 1017 / 1328, 1.3 |
| ×20 c1 | checkpoint | 813 / 1100 / 1289, 1.2 | 689 / 812 / 998, 1.5 |
| ×20 c8 | added | 5199 / 7583 / 8614, 1.5 | 1980 / 2616 / 3118, 3.7 |
| ×20 c8 | checkpoint | 2377 / 3207 / 3713, 3.3 | 2088 / 2688 / 3492, 3.6 |

审计阶段耗时（`audit_mean_total_ms`）基本不变（×20 c1 约 670–740，向量扫描占绝大部分）；收益来自审计之外的 scope 解析：
×20 `added` 的 p50 少约 800ms（与基线「多约 700ms」吻合），checkpoint 少约 120ms。c8 下 qps 提升主要来自去掉每请求的大量
`Vec<String>` 克隆与 SQLite 大 IN 查询对线程池/连接的占用。

### 精确符号检索与 flask 慢路径（未解决项）
- exact 在大 scope 下的阈值（`exact_max_scope_blobs`，位于 oce-config，非本轮范围）未改；`SymbolSearchStore` 已不再依赖 2 万个绑定参数，
  建议把默认阈值调高或取消后再单独测量。
- flask 小库 p95≈75ms：已排除预热（iterations=12 不变）、排除特定题目（每 10 题一组 p95 均约 75ms）；约 5–7% 的请求稳定多出 ~70ms，
  审计里落在 `dense` 阶段（flask 向量扫描本身应 <1ms），疑似向量库 `blocking`/线程池调度或路径通道，属 oce-vector，建议 perf-vector 跟进。

## 索引优化（perf-indexing）

测量口径同上（cc-switch，batch=20，进程内零延迟 embedder，SQLite 文件库）。**注意测试机当时同时有其他 agent 在编译/压测**
（`load average` 2–10，磁盘还曾短暂写满），绝对值比文首基线慢且抖动大，所以下表一律是**同一时段背靠背 A/B**：
base = 优化前（`rust/rewrite` 60e38ab），new = 本轮。每组 3 次（并发 4/8 各 2 次、×20 各 1 次，受时间限制）。

### 改动

| # | 改动 | 位置 |
|---|---|---|
| 1 | chunk_write 批量化：整批 chunk 一条多行 INSERT；blob_chunks / symbol_occurrences 跨 blob 合并成多行 INSERT（按 `MAX_BIND_PARAMS` 分批）；新增 `BlobRepository::save_chunk_links`，**不再整体 `save` blob 行**，status 只经 `mark_status_if` 条件更新改变（消除「用旧快照覆盖并发已提交状态」的窄窗口） | `oce-core/ports.rs`、`oce-store/blob.rs`、`indexing.rs::write_chunked` |
| 2 | 切块并行：`oce-chunk::batch`（专用 rayon 池，线程数=核数，8MB 栈）；一批 blob 在一个 `spawn_blocking` 内并行「切块 + `extract_symbols`」，符号提取不再占 async 线程；tree-sitter `Parser` 是 `thread_local`，rayon 线程各持一份，「并行结果 == 串行结果」有测试覆盖 | `oce-chunk/batch.rs` |
| 3 | ingest 批量化：`get_many` 一次读；新 blob / 忽略 / 二进制 blob 一条多行 upsert；staging 多行 INSERT（`save_staging_many`）；已存在 blob 只做一条批量 `UPDATE last_seen`（不再 save 旧快照）；`mark_ready` 用 `delete_staging_many`；`chunk_pending` 用 `get_staging_many` | `indexing.rs`、`blob.rs` |
| 4 | 嵌入流水线：后台任务 `buffered(embed_concurrency)` 并发嵌入（保序），经有界 channel 交给写向量库的循环，网络等待与 upsert 重叠；已就绪的相邻批次合并成一次 upsert（≤512 行）。`IndexingService::with_embed_concurrency(n)`（默认 4，**装配层应传 `embedding.max_concurrency`**） | `indexing.rs::embed_chunks` |
| 5 | 路径索引：路径向量嵌入与主嵌入 `tokio::join!` 并行，写入仍在 blob 置 ready 之后（保持「路径索引里都是 ready blob」），不再主流程结束后串行再嵌一轮 | `indexing.rs::embed_paths/write_paths` |
| 6 | SQLite 写事务调优：每次 `begin` 补设 `wal_autocheckpoint=10000`、`cache_size=-65536`、`temp_store=MEMORY`（`synchronous=NORMAL` + WAL 不变，持久性不变）。动机：新增的 `idx.cw_commit` 子阶段显示 `COMMIT` 占 chunk_write 的 70%——默认 1000 页就在提交线程里做带 fsync 的 checkpoint；对照实验把数据目录放 `/dev/shm`，总耗时约 24s→13s，证明瓶颈是磁盘 fsync | `oce-store/conn.rs` |

### 结果

cc-switch 1030 文件，并发 1，3 组配对（base→new）：

| 组 | base s | new s | 倍数 | load1 |
|---|---|---|---|---|
| 1 | 36.7 | 19.9 | 1.85× | 3.8 |
| 2 | 49.0 | 35.0 | 1.40× | 3.2→5.1（new 那次被其他 agent 的压测挤占） |
| 3 | 43.4 | 23.1 | 1.88× | 9.9 |
| **中位数** | **43.4 s（23.7 files/s）** | **23.1 s（44.6 files/s）** | **1.9×** | |

只做 1–5（未含 6 的 PRAGMA）、机器较安静时另测 3 组：base 26.5 / 25.7 / 41.1 → new 17.4 / 18.6 / 24.2 s（1.4–1.7×，约 39→57 files/s）。
即：批量化 + 并行 ≈ 1.5×，PRAGMA 再带来 ≈ 1.2–1.4×（commit / mark_ready / ingest 三项显著下降）。

阶段耗时分解（并发 1，`idx.*` 墙钟累计 s；取 load≈3 的一组配对）：

| 阶段 | base | new（1–5） | new（1–6，+PRAGMA） |
|---|---|---|---|
| chunk_cpu（切块+符号，含排队） | 5.6 | 2.1–3.4 | 4.2 |
| chunk_write | 13.0 | 7.2–7.7 | 4.5（commit 2.5 / links 1.6 / chunks 0.3） |
| ingest | 1.1 | 0.6 | 0.3 |
| mark_ready | 1.8 | 1.1–1.2 | 0.3 |
| upsert（oce-vector，非本轮范围） | 11.0 | 3.9–4.6 | 6.5 |
| paths | 1.6 | 1.0–1.5 | 1.7 |

chunk_cpu 现在是「整批并行」的墙钟（一批 20 文件一次返回，含等 rayon 池），不再是 20 次串行之和。
upsert 与 paths 两行是 `oce-vector` 自己的 SQLite（未调优），受机器负载影响大，是现在最大的一块。

×20（20600 blob，并发 1，各 1 次，同一时段背靠背，load 5.0 / 2.4）：

| | 耗时 s | files/s | chunk_write | upsert | cw_commit | cw_links |
|---|---|---|---|---|---|---|
| base | 1395.7 | 14.8 | 618.5 | 308.5 | - | - |
| new（1–6） | 845.4 | 24.4 | 337.8 | 218.8 | 170.0 | 153.8 |

文首的 727.6s 是机器空闲时的基线；当天测试机繁忙，同一个 base 二进制跑出 1395s，所以只看同时段倍数：**1.65×**。

并发扩展性（cc-switch，`--concurrency N`，各 2 次）：

| 并发 | base s（files/s） | new s（files/s） |
|---|---|---|
| 1 | 36.7–49.0（21–28） | 19.9–35.0（29–52） |
| 4 | 21.4 / 25.4（48 / 40） | 15.4 / 14.8（67 / 70） |
| 8 | 25.3 / 20.0（41 / 52） | 15.3 / 14.9（67 / 69） |

### 剩余串行点（并发 4/8 停在约 15s 的平台）

1. **向量库写门**（`oce-vector` 的 `write_gate` + 它自己的 SQLite 连接与 checkpoint）：并发 8 时 `idx.upsert` 累计 45s、`idx.paths`（路径向量 insert）累计 32s，都在排队。
   它的 SQLite 没有本轮的 PRAGMA 调优（`wal_autocheckpoint` 默认 1000）。建议 `oce-vector` 同样放大 `wal_autocheckpoint`，并确认路径库是否与主库共用同一写门。
2. **SQLite 单写者**：并发 8 时 `cw_begin`（等 `BEGIN IMMEDIATE`）累计 5–7s，单写连接 + 更大事务已无余量，只能减少写入的页数。
   `symbol_occurrences` 有 3 个索引，其中 `ix_symbol_occurrences_identifier` 与唯一索引 `(identifier, blob_name, content_hash, kind)` 的前缀重复，
   可在 `oce-db` 迁移里删掉（写放大少约 1/3；×20 时 `cw_links` 154s、`cw_commit` 170s 主要就是它）。**这是 oce-db 的改动，本轮未做。**
3. 真实网络 embedder 下嵌入与写入的重叠由第 4 项流水线覆盖（测试用 100ms 延迟的 embedder：10 批、并发 5 时 <0.9s，串行需 1s+）。
   同步模式下 `embed_sync`（`retrieval_service.rs`，非本轮范围）仍按 `SYNC_EMBED_BLOB_BATCH` 逐组调用 `embed_pending`，组与组之间不重叠，
   建议改为组间并发（≤ `embedding.max_concurrency`）。

### 已知限制
- PG 下并发 ingest 同一**新** blob 时，后到的 upsert 仍可能把已 ready 的 blob 写回 pending（SQLite 因 `BEGIN IMMEDIATE` 串行化不受影响；Python 原版同样存在）。
  彻底解决需要「冲突时仅当原状态为 error 才重置 status」的专用 upsert，本轮未加。

## 向量检索优化（perf-vector）

测量口径：测试机 8 核，期间有其他 agent 同时编译/跑测，`load average` 1–12、hypervisor steal 0–67%，绝对值抖动大。
所有对比都是**同一时段背靠背交替跑 3 次取中位数**（A=优化前 `rust/rewrite` 的向量库，B=本分支），load/steal 记录在测试机
`/data/oce-bench/agents/perf-vector/{pa,pf}/run.log`、`/dev/shm/pv-out/*.log`。微基准为 `oce-vector/examples/vector_bench.rs`
（165270 行 × 1024 维、每 blob 8 行、20659 个 blob、top-30，数据放 tmpfs，故写入对比偏保守：tmpfs 无 fsync，WAL 的收益未体现）；
召回测试为 `examples/vector_recall.rs`。端到端为 `oce-perf`。

### 做了什么
| 项 | 实现 |
|---|---|
| 存储布局 | `table.rs`：行主序 `f32`（已归一化）分段连续存储（每段 8192 行，增长不整体搬迁）；blob_name→`u32` blob id；blob→行号倒排；删除 swap-remove 并修正索引，无墓碑 |
| scope 过滤 | 入口一次性把名字解析为 blob id（自定义快速哈希，含 murmur 终结混合——第一版哈希低位冲突，20k 名字解析曾花 ~70ms），再按倒排置位成行位图（天然去重、有序）；全覆盖退化为全表顺序扫描；扫描中不再有字符串哈希/比较 |
| SIMD | `pulp 0.21` 安全 API 运行时分派（AVX2/FMA 等，通用 x86-64 目标可用，无 `unsafe`）。注意：点积必须以 trait 泛型而不是闭包传入分派区域，否则闭包不被内联、退化成软件 fma（实测比标量还慢 2 倍） |
| 多查询批量 | `search_batch` 一次扫描对每行算 Q 个点积，每查询独立小顶堆；`search` 即 Q=1；Milvus 的 `search_batch` 并发发请求 |
| 并行度 | 进程内唯一共享扫描线程池（核数，`OCE_VECTOR_SCAN_THREADS` 覆盖），按工作量（行×维×Q，每分片≥4M 乘加）分片，小库不并行；各分片局部堆再归并，同分按主键升序保证确定 |
| 小库同步 | 工作量 ≤2M 乘加（约 1ms）的检索直接在调用任务线程内完成，不走 `spawn_blocking` |
| int8 粗排+f32 精排 | 每行对称量化（+25% 内存），粗排取 `max(10k,100)` 候选再用 f32 精排，**返回精确分**；扫描行数 <20000 时不启用；`OCE_VECTOR_QUANT=off` 关闭（默认开） |
| 写入 | 归一化/编码/`Arc<str>` 在锁外；一个事务内按 64 行一条多行 `INSERT OR REPLACE`（语句文本固定，复用 prepared）；SQLite 改 WAL+NORMAL；内存表在写锁内仅 memcpy；`paths` 同路径；启动按 rowid 分页顺序加载、边读边归一化 |

### 微基准（165k×1024，8 线程，中位数 ms；A=优化前）
| 指标 | A 优化前 | B1 新·f32 精确 | B2 新·int8 粗排(默认) |
|---|---|---|---|
| 全库扫描 p50 | 108 | 85 | **7.5** |
| 全 scope（2 万 blob 名）p50 | 490 | 88 | **17.7** |
| 5% scope p50 | 10.9 | 4.2 | 4.5 |
| 4 查询：`search_batch` / 逐条 | 1984 / 1821（默认逐条） | 83 / 256 | 63 / 158 |
| 8 并发 qps | 6.0 | 18.0 | **43.5** |
| 8 并发 p50 | 1377 | 419 | 193 |
| upsert 16.5 万行（64 行/批，tmpfs） | 37.7 s | 19.0 s | 19.3 s |

（A 列来自首轮 3 次背靠背，B 列来自修复哈希后的第二轮 3 次，A 的全 scope 490ms 即「按 String 哈希 + 候选物化」的代价；
B1 首轮（哈希未修）全 scope 为 99ms、qps 12.2，修复后 88ms、18.0。）
单线程消融（首轮，同负载）：`OCE_VECTOR_SCAN_THREADS=1` 下全库扫描 f32 约 400ms（内存带宽受限，约 1.7GB/s，8 线程约 6GB/s）——
这台 VM 上扫描受 DRAM 带宽限制，SIMD 与标量的差别很小（小数据 2000 行内 0.57ms vs 0.65ms），所以真正的收益来自读更少的字节（int8）和多查询共享一次扫描。

### int8 召回（`vector_recall`，16.5 万行×1024，30 个查询，top-30）
随机向量（区分度最差）与 200 簇向量：recall@30 = **1.0**，最差单查询召回 1.0；延迟 exact ≈ 90ms → quant ≈ 11–20ms（3 轮）。
单测 `quantized_recall_at_30_on_random_vectors` 要求 ≥0.99。结论：达到采用条件，默认开启并保留开关。

### oce-perf 端到端（背靠背 3 次中位数；p50/p95/p99 ms；`dense` = 审计 dense 阶段均值）
cc-switch ×1（8252 向量行）：
| 场景 | 方式 | A p50/p95 | B p50/p95 | A qps | B qps | A dense | B dense |
|---|---|---|---|---|---|---|---|
| c1 | added | 91/116 | 24/91 | 12.1 | 21.1 | 46.9 | 19.6 |
| c1 | checkpoint | 63/98 | 13/88 | 19.5 | 26.3 | 36.9 | 20.4 |
| c8 | added | 213/369 | 201/307 | 33.8 | 38.5 | 88.5 | 33.6 |
| c8 | checkpoint | 181/285 | 108/199 | 48.3 | 63.7 | 99.6 | 33.3 |

cc-switch ×20（16.5 万向量行；注：此轮 B 为 f32 精确扫描前的首版，未含 int8 与哈希修复，数字偏保守）：
| 场景 | 方式 | A p50/p95/p99 | B p50/p95/p99 | A qps | B qps | A dense | B dense |
|---|---|---|---|---|---|---|---|
| c1 | added | 1292/1679/1704 | 778/1178/1207 | 0.8 | 1.3 | 521 | 71 |
| c1 | checkpoint | 598/708/806 | 203/308/347 | 1.7 | 4.7 | 494 | 72 |
| c8 | added | 4279/5704/7178 | 3718/5121/5618 | 1.8 | 2.1 | 757 | 102 |
| c8 | checkpoint | 1991/2561/2794 | 1205/1688/1880 | 3.9 | 6.5 | 1078 | 132 |

端到端剩余耗时已不在向量库：`added` 路径是 2 万 blob 名的 `blob_statuses` + 排序去重，`checkpoint` 路径是 `chain_members`（见上文「热点」第 6 项，属检索管线）。
dense 阶段 ×20 下 521→71ms（c1）、757→102ms（c8），再叠加 int8 与哈希修复后的微基准还会更低。

索引（cc-switch ×1，c1，`idx.upsert` 累计 ms，3 次：A 15618/21445/13417，B 7203/7832/3294；中位数 15.6s → 7.2s，约 2.2×；总耗时中位数 57.4s → 51.7s，受 SQLite 其余写入与负载影响）。

### flask 小库（≈560 向量行）尾延迟：p95/p99 的 ~70ms 慢路径
flask，iterations=5，3 次中位数（A→B，ms）：
| 场景 | 方式 | p50 | p95 | p99 | qps | dense 均值 |
|---|---|---|---|---|---|---|
| c1 | added | 3.9→3.8 | 58.5→45.2 | 67.4→59.4 | 114→146 | 2.3→0.6 |
| c1 | checkpoint | 3.3→3.1 | 61.4→47.6 | 71.0→65.2 | 119→155 | 2.9→0.6 |
| c8 | added | 16.0→14.4 | 87.2→84.8 | 91.1→90.8 | 200→227 | 9.0→0.7 |
| c8 | checkpoint | 9.2→7.6 | 82.2→80.0 | 85.7→83.9 | 292→353 | 8.2→0.5 |

**结论：该慢路径没有被消除，且不在向量库内。** 小库检索现在在调用线程同步完成（dense 阶段均值 0.5–0.7ms），仍有 ~5% 请求稳定多出 ~45–80ms，
说明病因在向量检索之外（与 cc-switch 同样呈现 p50≈13–24ms 而 p95≈90ms 的形态，且 base/new 都有）。已排除：`spawn_blocking` 调度、rayon 唤醒、锁等待（小库路径已无这些）。
建议 perf-retrieval 继续从管线其它阶段（审计之外的 scope/`blob_statuses`、SQLite 单连接排队、sqlx 池）定位。

### 新增依赖与开关
`pulp 0.21`（间接：bytemuck、num-complex、reborrow）、`futures`（workspace 已有）；需要更新 workspace `Cargo.lock`。
环境变量：`OCE_VECTOR_SIMD=off`、`OCE_VECTOR_SCAN_THREADS=N`、`OCE_VECTOR_QUANT=off`（均仅用于排查/对比）。
已知限制：启动加载 16.5 万行仍需十几秒（sqlx 逐行跨线程取数），后续可考虑把向量与元数据分表或直接存归一化向量。
