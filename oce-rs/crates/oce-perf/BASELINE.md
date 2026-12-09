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

## 核数受限与再优化（perf2）

背景：此前数据都是 8 核机器 + 8 路并发，不具普适性。本节在**限制核数**下重测（`taskset` 亲和性与 cgroup `CPUQuota`），
并按剖析结果继续优化。测试机是云主机（vCPU steal 6–15%、内存带宽与其它 agent 共享），**所有对比都是同一时段交替背靠背**
（`tools/baseline/run-scaling-ab.sh`，A B A B…），完整矩阵 N=1，关键格子另做 N=3 取中位数；绝对值有噪声，看同批次相对值。
约 5% 请求多出 ~70ms 的尾延迟（p95≈75–85ms）在所有核数、优化前后都存在，属环境噪声，下表 p95/p99 的差异大多不要解读。
本节实验固定在 4–7 号核（0–3 号核被其它 agent 占用）。

### 脚本用法（8 核完整矩阵由主会话跑）

```bash
# 矩阵：限制 × 语料 × 检索并发，结果 <out>/<限制>/<语料>-c<并发>.json，汇总 <out>/summary.md
tools/baseline/run-scaling.sh --bin /data/oce-bench/bin/oce-perf --out /data/oce-bench/results/scaling-8core \
    --limits "ts:0 ts:0-1 ts:0-3 ts:0-7 cg:200 cg:400" --corpora "flask cc-switch cc-switch:5" --conc "1 2 4 8"
# 限制写法：ts:<cpulist>（taskset）、cg:<百分比>[@cpulist]（systemd-run --scope -p CPUQuota=N%，可再叠加 taskset）、none
# 同时段 A/B（交替 N 次，输出中位数对比表）：
tools/baseline/run-scaling-ab.sh <outdir> 3 base=<旧二进制> new=<新二进制> --limits "ts:0-1" --corpora "cc-switch" --conc "1 4"
python3 tools/baseline/scaling-compare.py A=dirA1,dirA2 B=dirB1,dirB2     # 手动对比已有目录
```
每个（限制 × 语料）先跑一次 `search`（含索引，记录索引耗时与 files/s），其余并发用 `--reuse-index` 复用同一数据目录；
临时数据放 `--data-root`（默认 `/data/oce-bench/scaling-data`，每个组合用完即删）。`cc-switch:20`（20600 blob）很慢，按需加。
`oce-perf` 现在会在 JSON 里输出 `env_build_ms`（装配 + 向量库启动加载耗时）。

### 线程池核查：按可用核数自动缩放，没有写死/过量
在 `taskset -c 4` / `4-5` / `4-7` 与 `CPUQuota=200%`（叠加 `taskset 4-7`）下枚举进程线程名：

| 限制 | oce-chunk（切块 rayon） | oce-vscan（向量扫描） | tokio worker | sqlx-sqlite |
|---|---|---|---|---|
| 1 核 | 1 | 1 | 1（+ blocking 线程按需） | 连接池 5（每连接 1 线程，空闲不占 CPU） |
| 2 核 | 2 | 2 | 2 | 同上 |
| 4 核 | 4 | 4 | 4 | 同上 |
| 配额 200%（亲和性 4 核） | 2 | 2 | 2 | 同上 |

tokio（1.54 起用 `std::thread::available_parallelism`）、切块池、扫描池都取 `available_parallelism`（Linux 上同时考虑
`sched_getaffinity` 与 cgroup v2 `cpu.max`），所以配额场景也是 2 线程而不是 4 或 8。三个池各自只在对应阶段忙（索引时扫描池空闲，
检索时切块池空闲），不存在「扫描池 + 切块池 + tokio 同时满核」。唯一的小问题：1 线程的扫描池仍会把分片投到池里，调用线程阻塞等待，
白白多一次线程切换与两个分片——已修（见优化 2）。

### 剖析（2 核，`perf -F 499 --call-graph dwarf`）
- **索引**（cc-switch ×2，45.6s）：CPU 分布 切块线程 49%（tree-sitter 25% + **regex `BoundedBacktracker` 8.8%**）、sqlx 线程 31%
  （`sqlite3_step` 24%，pwrite 7%，checkpoint 4.7%）、tokio 线程 19%（含基准 embedder 与 sha256，非产品开销）。阶段墙钟：chunk_cpu 14.8s、
  chunk_write 11.6s（commit 6.0 / links 4.4）、**upsert 9.0s**、mark_ready 2.0、paths 1.9；整条链仍是串行 await，2 核没有吃满。
- **检索**（×5，41k 向量行，并发 4）：int8 粗排扫描线程 45% CPU、SQLite 取数 ~10%、候选堆里同分比较主键的 `memcmp` 6–7%
  （基准用特征哈希 embedder，粗排整数分数大量同分；真实 embedding 基本不会，属基准伪影）。
- **启动加载**（×5，41k 行）：5.5–7.5s，分散在 sqlx 逐行取数/分配/`from_utf8`/量化 `roundf`，没有单一热点；
  试过「下一页读取与本页解码并行」的流水线，2 核下没有变快反而多 ~75MB 峰值内存，已放弃。

### 采纳的优化（每项单独 commit）
| # | 改动 | 位置 | commit |
|---|---|---|---|
| 1 | 符号提取正则的词边界改用 ASCII `(?-u:\b)`：Unicode `\b` 让 regex 的 DFA 遇到任何非 ASCII 字节（中文注释/emoji）就放弃，整段退回逐位置回溯；标识符本来只含 ASCII，唯一差别是「标识符后紧跟非 ASCII 字母」 | `oce-chunk/src/symbols.rs` | 259ca1d |
| 2 | int8 粗排阈值 20000 → **2048 行**（`OCE_VECTOR_QUANT_MIN_ROWS` 可覆盖）：1 万行库 f32 扫描读 40MB，int8 只读 10MB，精排池 300 行只多读 1.2MB，仍返回精确分；扫描池只有 1 线程时调用线程内串行；`quantize` 取整改成可向量化的写法（去掉逐元素 `roundf`） | `oce-vector/src/kernel.rs` | 7c2ae06 |
| 3 | 向量库（`oce_vectors.db`）新建时 `page_size=16384`（一行 4KB 向量+正文不再落进溢出页链）、`wal_autocheckpoint=10000`、`cache_size=64MB`、`temp_store=MEMORY`（`synchronous=NORMAL` 不变，**持久性不变**；已有库保持原页大小，仅 pragma 生效）；启动加载按列序号取值、向量借用行缓冲解码并就地归一化 | `oce-vector/src/embedded.rs` | 4ab0531 |
| 4 | 脚本与基准输出 | `tools/baseline/*`、`oce-perf` | c36a175 |

未采纳/已评估：启动加载流水线（无收益、+75MB，已回退）；`added` 与 `checkpoint` 的 p50 差异（×5 在 2 核 c1 约 24 vs 14ms）在 N=3 里不稳定，
与同时段内存带宽噪声同量级，没有找到稳定的额外成本；`begin()` 每事务 3 条 PRAGMA（oce-store）实测占比可忽略。

### 数据：1/2/4 核 × 并发 矩阵（优化前 → 优化后，同时段交替，N=1，全部格子）
语料：cc-switch（1030 文件，8252 向量行）、cc-switch ×5（5150 文件，41315 向量行）；flask（226 文件，563 行）两版无差别，略
（flask 另做 N=3：ts:4 c1 qps 108→113、ts:4-7 c1 119→147，均在噪声内，无回退）。延迟 ms，格式 p50/p95/p99, qps。
来自 `oce-perf search`（进程内零延迟 embedder，rerank/LLM/意图外呼全关）。

**checkpoint**（p50/p95/p99 ms, qps）

| 限制 | 语料 | 并发 | 优化前 | 优化后 |
|---|---|---|---|---|
| 1 核 (taskset 4) | cc-switch | 1 | 12.2/84.0/87.5, 27.5 | 6.1/79.0/80.7, 48.3 |
| 1 核 (taskset 4) | cc-switch | 2 | 88.0/179.3/194.6, 28.2 | 7.3/183.2/273.8, 49.8 |
| 1 核 (taskset 4) | cc-switch | 4 | 112.3/277.5/375.6, 29.4 | 83.2/195.5/288.0, 51.8 |
| 1 核 (taskset 4) | cc-switch | 8 | 291.0/393.9/406.9, 28.6 | 112.4/307.7/386.9, 52.5 |
| 1 核 (taskset 4) | cc-switch-x5 | 1 | 86.2/98.2/102.7, 15.8 | 84.0/94.1/99.1, 17.5 |
| 1 核 (taskset 4) | cc-switch-x5 | 2 | 104.5/203.2/284.7, 16.6 | 171.6/205.3/278.4, 17.0 |
| 1 核 (taskset 4) | cc-switch-x5 | 4 | 217.4/382.6/479.6, 16.2 | 198.6/413.4/585.3, 17.5 |
| 1 核 (taskset 4) | cc-switch-x5 | 8 | 480.0/596.9/687.0, 17.0 | 426.0/798.4/994.9, 17.6 |
| 2 核 (taskset 4-5) | cc-switch | 1 | 7.8/78.1/79.8, 42.2 | 5.0/72.1/75.2, 69.8 |
| 2 核 (taskset 4-5) | cc-switch | 2 | 14.6/87.8/93.6, 51.0 | 8.1/77.5/81.2, 88.3 |
| 2 核 (taskset 4-5) | cc-switch | 4 | 87.6/107.1/177.3, 56.6 | 12.0/88.2/102.1, 107.4 |
| 2 核 (taskset 4-5) | cc-switch | 8 | 108.2/218.3/290.9, 61.3 | 87.2/111.8/200.2, 111.5 |
| 2 核 (taskset 4-5) | cc-switch-x5 | 1 | 15.3/83.5/87.4, 26.8 | 14.2/83.8/88.1, 27.3 |
| 2 核 (taskset 4-5) | cc-switch-x5 | 2 | 84.0/100.2/170.6, 30.9 | 82.9/97.7/112.9, 33.4 |
| 2 核 (taskset 4-5) | cc-switch-x5 | 4 | 105.0/207.1/292.3, 32.0 | 103.7/204.2/288.4, 33.3 |
| 2 核 (taskset 4-5) | cc-switch-x5 | 8 | 206.7/413.7/515.9, 34.4 | 205.9/393.9/490.5, 34.5 |
| 4 核 (taskset 4-7) | cc-switch | 1 | 6.3/66.5/72.8, 66.3 | 5.6/74.6/78.2, 60.0 |
| 4 核 (taskset 4-7) | cc-switch | 2 | 8.9/74.4/77.8, 88.0 | 6.7/76.6/80.1, 100.5 |
| 4 核 (taskset 4-7) | cc-switch | 4 | 15.1/86.7/93.4, 103.7 | 9.3/81.2/86.8, 150.0 |
| 4 核 (taskset 4-7) | cc-switch | 8 | 85.4/108.4/188.7, 115.0 | 15.7/92.9/105.6, 197.9 |
| 4 核 (taskset 4-7) | cc-switch-x5 | 1 | 10.8/76.0/81.0, 37.6 | 10.3/76.1/79.6, 39.0 |
| 4 核 (taskset 4-7) | cc-switch-x5 | 2 | 15.7/83.0/91.4, 53.0 | 25.2/94.5/107.7, 40.6 |
| 4 核 (taskset 4-7) | cc-switch-x5 | 4 | 85.0/107.2/175.6, 58.9 | 88.1/107.2/182.8, 54.6 |
| 4 核 (taskset 4-7) | cc-switch-x5 | 8 | 104.3/201.2/288.8, 65.6 | 107.6/272.3/325.1, 59.7 |
| 配额 200%（亲和性 4-7） | cc-switch | 1 | 6.1/67.8/73.9, 65.6 | 5.2/74.7/78.1, 62.5 |
| 配额 200%（亲和性 4-7） | cc-switch | 2 | 9.9/77.4/81.1, 76.9 | 7.5/76.7/80.8, 90.6 |
| 配额 200%（亲和性 4-7） | cc-switch | 4 | 22.6/89.4/93.0, 86.1 | 9.4/85.5/101.8, 141.8 |
| 配额 200%（亲和性 4-7） | cc-switch | 8 | 96.7/172.9/186.8, 87.3 | 45.1/122.6/140.1, 157.5 |
| 配额 200%（亲和性 4-7） | cc-switch-x5 | 1 | 12.0/76.0/81.6, 34.4 | 13.7/81.9/88.4, 29.1 |
| 配额 200%（亲和性 4-7） | cc-switch-x5 | 2 | 23.6/88.2/97.9, 43.0 | 70.9/94.6/106.5, 38.4 |
| 配额 200%（亲和性 4-7） | cc-switch-x5 | 4 | 93.4/141.5/178.1, 47.0 | 91.4/132.4/178.1, 49.5 |
| 配额 200%（亲和性 4-7） | cc-switch-x5 | 8 | 190.5/275.1/334.5, 46.4 | 157.5/237.5/300.4, 52.6 |

**added**（p50/p95/p99 ms, qps）

| 限制 | 语料 | 并发 | 优化前 | 优化后 |
|---|---|---|---|---|
| 1 核 (taskset 4) | cc-switch | 1 | 13.4/84.6/88.0, 25.6 | 7.4/80.3/83.2, 39.4 |
| 1 核 (taskset 4) | cc-switch | 2 | 90.5/181.9/194.4, 25.2 | 7.9/185.8/274.1, 44.2 |
| 1 核 (taskset 4) | cc-switch | 4 | 115.3/283.5/309.8, 26.8 | 90.3/215.8/323.4, 42.8 |
| 1 核 (taskset 4) | cc-switch | 8 | 298.7/410.8/495.6, 27.0 | 184.8/385.4/497.3, 44.1 |
| 1 核 (taskset 4) | cc-switch-x5 | 1 | 95.5/107.8/176.9, 11.2 | 92.4/103.2/174.9, 12.4 |
| 1 核 (taskset 4) | cc-switch-x5 | 2 | 119.1/278.7/378.2, 13.2 | 177.8/285.7/390.6, 14.4 |
| 1 核 (taskset 4) | cc-switch-x5 | 4 | 294.5/419.9/512.7, 13.8 | 220.4/502.2/614.3, 15.1 |
| 1 核 (taskset 4) | cc-switch-x5 | 8 | 518.7/783.9/874.0, 14.3 | 494.0/914.3/1101.4, 15.0 |
| 2 核 (taskset 4-5) | cc-switch | 1 | 8.6/78.6/80.6, 41.1 | 6.0/74.3/77.0, 58.5 |
| 2 核 (taskset 4-5) | cc-switch | 2 | 16.9/89.3/95.7, 47.6 | 9.2/80.3/85.0, 73.5 |
| 2 核 (taskset 4-5) | cc-switch | 4 | 89.3/114.8/192.8, 52.6 | 15.9/93.1/101.1, 90.8 |
| 2 核 (taskset 4-5) | cc-switch | 8 | 112.7/281.9/369.7, 55.7 | 92.6/183.4/280.4, 91.2 |
| 2 核 (taskset 4-5) | cc-switch-x5 | 1 | 29.3/89.4/93.6, 20.2 | 23.7/89.9/95.6, 20.5 |
| 2 核 (taskset 4-5) | cc-switch-x5 | 2 | 90.5/107.2/174.8, 25.2 | 88.9/108.9/181.8, 26.4 |
| 2 核 (taskset 4-5) | cc-switch-x5 | 4 | 112.1/279.7/296.8, 28.5 | 111.3/283.0/301.8, 27.8 |
| 2 核 (taskset 4-5) | cc-switch-x5 | 8 | 285.1/489.7/611.0, 28.6 | 273.5/494.2/608.8, 29.4 |
| 4 核 (taskset 4-7) | cc-switch | 1 | 7.4/69.2/74.7, 56.5 | 6.5/72.2/77.0, 56.4 |
| 4 核 (taskset 4-7) | cc-switch | 2 | 10.1/77.1/81.5, 77.1 | 8.2/78.2/82.4, 85.8 |
| 4 核 (taskset 4-7) | cc-switch | 4 | 19.7/91.7/95.9, 88.5 | 10.7/84.0/94.6, 124.6 |
| 4 核 (taskset 4-7) | cc-switch | 8 | 87.7/173.6/193.7, 107.3 | 77.9/107.7/186.2, 141.8 |
| 4 核 (taskset 4-7) | cc-switch-x5 | 1 | 18.0/84.1/88.2, 26.4 | 16.2/80.8/85.8, 29.0 |
| 4 核 (taskset 4-7) | cc-switch-x5 | 2 | 69.4/91.6/98.1, 39.5 | 71.2/93.3/102.5, 38.0 |
| 4 核 (taskset 4-7) | cc-switch-x5 | 4 | 91.7/114.2/179.6, 48.5 | 94.1/126.7/209.6, 45.0 |
| 4 核 (taskset 4-7) | cc-switch-x5 | 8 | 120.8/283.5/297.4, 53.7 | 123.7/289.8/394.2, 50.1 |
| 配额 200%（亲和性 4-7） | cc-switch | 1 | 7.5/67.1/75.5, 57.8 | 6.6/76.2/77.8, 53.4 |
| 配额 200%（亲和性 4-7） | cc-switch | 2 | 10.8/78.6/84.3, 71.2 | 9.2/81.8/85.3, 74.8 |
| 配额 200%（亲和性 4-7） | cc-switch | 4 | 37.9/90.6/94.4, 85.9 | 12.8/89.0/111.5, 111.2 |
| 配额 200%（亲和性 4-7） | cc-switch | 8 | 91.4/173.9/189.3, 90.3 | 59.8/116.4/184.4, 131.5 |
| 配额 200%（亲和性 4-7） | cc-switch-x5 | 1 | 18.4/79.9/88.3, 27.1 | 23.6/92.6/100.9, 20.9 |
| 配额 200%（亲和性 4-7） | cc-switch-x5 | 2 | 60.7/92.8/100.2, 38.8 | 72.1/96.1/104.9, 36.7 |
| 配额 200%（亲和性 4-7） | cc-switch-x5 | 4 | 96.5/176.3/229.8, 41.7 | 99.6/184.7/196.8, 39.4 |
| 配额 200%（亲和性 4-7） | cc-switch-x5 | 8 | 172.9/306.5/359.8, 44.2 | 169.6/264.9/320.8, 47.8 |

### 数据：关键格子 N=3 中位数（交替 A B A B A B）
cc-switch 检索（checkpoint；p50 / qps）：

| 限制 | c1 | c4 |
|---|---|---|
| 1 核 | 9.7 → 5.5 ms，32.9 → 53.4 qps | 106 → 78 ms，32.6 → 55.4 qps |
| 2 核（前一轮 N=3，conc 1/4） | 7.8 → 5.7 ms，43.4 → 54.3 qps | 85 → 17 ms，58.8 → 93.7 qps |
| 4 核 | 7.0 → 4.5 ms，50.9 → 85.2 qps | 16.3 → 8.6 ms，100.2 → 151.9 qps |

索引耗时（s，files/s，中位数）：

| 限制 | 语料 | 优化前 | 优化后 |
|---|---|---|---|
| 1 核 | cc-switch | 24.1 s / 42.7 (n=3) | 21.3 s / 48.4 (n=3) |
| 2 核 | cc-switch | 18.3 / 56.2 (n=3) | 16.3 / 63.1 (n=3)（中间版本） |
| 4 核 | cc-switch | 15.5 / 66.5 (n=3) | 11.1 / 92.9 (n=3) |
| 1 核 | cc-switch ×5 | 156.6 / 32.9 (n=1) | 117.8 / 43.7 (n=1) |
| 2 核 | cc-switch ×5 | 113.6 / 45.3 (n=1)；中间版本 N=3：115.8 → 94.1 | 75.9 / 67.9 (n=1) |
| 4 核 | cc-switch ×5 | 84.3 / 61.1 (n=1) | 80.4 / 64.0 (n=1) |
| 配额 200% | cc-switch ×5 | 93.2 / 55.3 (n=1) | 84.6 / 60.9 (n=1) |

×5 索引阶段墙钟累计（s，base → new）：upsert（向量库写）1 核 30.0 → 14.5、2 核 25.3 → 9.8、4 核 22.6 → 12.3、配额 21.1 → 10.1；
chunk_cpu 1 核 63.5 → 49.6、2 核 33.2 → 23.4、4 核 16.8 → 16.9（4 核本来就是并行切块，regex 回溯占比小）。

### 结论
1. **检索**：收益集中在 1 万行量级的库在少核/高并发下（内存带宽受限，int8 粗排少读 3/4）：cc-switch 2 核 c4 p50 85→17ms、qps 59→94；
   1 核 c1 p50 −43%、qps +62%；4 核 c4 qps 100→152。×5（4 万行）本来就走 int8，两版持平（符合预期）。**少核下并发仍不扩展**：
   1 核 qps 基本恒定（只是排队），2 核到 c4 趋于平台——扫描是内存带宽受限，8 路并发各扫一遍整库互相抢带宽。
   真正的下一步是**并发请求合并成一次库扫描**（多请求共享一次内存读取，kernel 已有多查询批量，缺的是跨请求的聚合与每请求 scope 位图），
   本轮未做（需要每请求独立 scope 掩码与「leader 取走队列」协议，改动面较大）。
2. **索引**：向量库写入（upsert）墙钟减半（页大小 + checkpoint 调优，1 核 30→14.5s），切块 CPU 在少核下减 20–30%（regex）；
   ×5 总耗时 1 核 −25%、2 核 −33%、配额 −9%、4 核 −5%（内含噪声）。1 核时全部阶段争同一个核，总耗时≈各阶段 CPU 之和，
   仍有 tree-sitter（~25% CPU）、SQLite 写（pwrite/checkpoint）两块硬成本。
3. **内存**：本轮没有降低峰值 RSS（×5 约 500MB，其中相当一部分是基准自己持有的语料副本）。向量常驻 f32(4KB)+int8(1KB)/行；
   进一步可行的方向：精排副本改 f16（-2KB/行，约 -40%，代价是返回分数有 ~1e-4 的偏差，属于语义变化，需要主会话拍板）；
   chunk 正文不常驻内存而改为 top-k 命中后回库取（向量库已存正文，省 ~1–2KB/行，检索多一次 k 行主键查询）。
4. 其它未做：HTTP 层（axum + JSON）开销本轮没有测；组提交（多个并发上传合并事务）——WAL + NORMAL 下提交本身不 fsync，
   commit 耗时主要是随机键 B 树写页（chunks/blob_chunks 的内容哈希主键），合并事务并不能减少脏页数，收益不确定，未做。
5. 验收：`cargo test --workspace` 在测试机通过，除 4 个 PG 门控测试（oce-credentials/oce-metrics/oce-store）因测试库里已有其它分支应用的第 3 号迁移
   （`migration 3 was previously applied but is missing`）失败，与本轮改动无关（测试机 PG 用户无建库权限，无法隔离）；
   clippy `-D warnings`、`cargo fmt --check`（oce-vector/oce-chunk/oce-perf）通过。

### 8 核完整矩阵（最终版，2026-12-08）
二进制 `/data/oce-bench/final/oce-perf`（perf2 全部改动），`run-scaling.sh --limits "ts:0 ts:0-1 ts:0-3 ts:0-7 cg:200 cg:400"
--corpora "flask cc-switch cc-switch:5" --conc "1 2 4 8"`，完整表在测试机 `/data/oce-bench/results/scaling-8core/summary.md`。
checkpoint 方式，p50 ms / qps：

| 限制 | flask c1 | flask c8 | cc-switch c1 | cc-switch c8 | ×5 c1 | ×5 c8 | 索引 flask / cc / ×5（s） |
|---|---|---|---|---|---|---|---|
| ts:0（1 核） | 2.3 / 127 | 83.7 / 127 | 5.5 / 52.5 | 108 / 54.6 | 83.5 / 18.4 | 398 / 18.6 | 1.22 / 19.7 / 109 |
| ts:0-1（2 核） | 2.6 / 135 | 9.6 / 272 | 4.8 / 68.5 | 88.9 / 111 | 11.7 / 29.8 | 198 / 37.0 | 1.31 / 13.3 / 77.6 |
| ts:0-3（4 核） | 2.9 / 148 | 5.9 / 447 | 4.7 / 79.1 | 17.7 / 188 | 9.6 / 41.1 | 105 / 66.3 | 0.65 / 11.7 / 64.9 |
| ts:0-7（8 核） | 2.9 / 167 | 5.8 / 456 | 4.8 / 95.8 | 10.3 / 259 | 8.4 / 52.9 | 87.4 / 108 | 0.60 / 9.56 / 56.3 |
| cg:200 | 2.8 / 145 | 10.1 / 284 | 4.4 / 96.6 | 18.2 / 204 | 11.8 / 39.5 | 178 / 52.0 | 0.98 / 10.9 / 66.2 |
| cg:400 | 2.9 / 163 | 5.1 / 497 | 4.3 / 100 | 9.5 / 273 | 9.9 / 46.8 | 95.2 / 89.3 | 0.63 / 9.41 / 57.9 |

线程名统计（cc-switch，各名称出现过的最大数）：1/2/4/8 核下 `oce-vscan` 1/2/4/8、`oce-chunk` 1/2/4/8；cg:200 / cg:400 下为 2 / 4；
`sqlx-sqlite-worker` 4–6（每个连接一个线程，空闲不占 CPU）。没有任何池写死成整机核数。

### 测试机 CPU 节流：p95/p99 尾延迟与 ×5 双峰的根因
现象：所有配置下单并发 p95/p99 都在 55–80 ms（p50 只有 2–5 ms）；×5 在 1–2 核下 dense 阶段明显分两档（约 10 ms 与 60–90 ms，
中间几乎没有），1 核时慢的过半。排查过程：
1. `OCE_PERF_TRACE_SLOW_MS` 记录慢请求：慢请求不固定在某些题上（同一题 6 次里 3–5 次慢，符合随机分布）；慢的部分主要在 dense 阶段。
2. 换扫描线程配置（×5，c1，400 请求，dense ≥ 40 ms 的比例）：2 核默认 31%、2 核单线程扫描 42%、2 核 4 线程 28%、1 核 51%、
   4 核 20%——只随单次扫描的墙钟时间变化，与线程池无关。
3. 带符号剖析（1 核）：int8 粗排函数占 39.6%，其中一半采样落在同一条行数据加载指令 `vpmovsxbw (%rcx,%rax,1)` 上，进程 CPU 占用 98%。
4. 与 OCE 无关的 C 微基准（同一核反复顺序扫描 41315×1024 的 int8 数组）：耗时严格按「9 ms、9 ms、80 ms」循环，31–34% 为慢；
   8 个核同时各跑一份，比例相同；纯寄存器计算循环同样出现周期性停顿。
5. 单 vCPU 满载 10 s：`/proc/stat` 记到 user 30%、**steal 70%**；4 个 vCPU 同时满载时每核同样约 33%。guest 内 cgroup 无配额
   （`cpu.max = max`、`nr_throttled = 0`）。

结论：宿主机对每个 vCPU 做了约 30% 的 CPU 配额节流，周期约 100 ms。请求只要碰上配额用完，就要多等 70–80 ms，
所以尾延迟与阶段无关；CPU 时间越长的请求越容易碰上（×5 单次扫描 10–20 ms → 1 核下过半）。这台「8 核」机器持续满载时
实际算力约 2.4 个物理核；vmstat `st` 显示 3–9% 是因为分母包含空闲时间。本文件所有绝对数值都在这种节流下测得，
同时段交替的 A/B 不受影响。另一台无节流的机器上，同一二进制单并发 p99 5.3 ms、零慢请求。

### 大仓库 openidea（2026-12-08）
`run-scaling.sh --limits "ts:0 ts:0-1 ts:0-3 ts:0-7" --corpora openidea --conc "1 8" --iterations 2`（oce-perf 上传 8984 个文件，
服务端准入规则过滤后 44,331 chunk），结果 `/data/oce-bench/results/scaling-openidea/summary.md`。checkpoint 方式，p50 ms / qps：

| 限制 | c1 | c8 | 索引 s（files/s） |
|---|---|---|---|
| ts:0（1 核） | 88.4 / 14.9 | 572 / 14.3 | 203（44） |
| ts:0-1（2 核） | 21.9 / 21.4 | 287 / 28.3 | 156（58） |
| ts:0-3（4 核） | 15.9 / 27.4 | 124 / 49.9 | 131（69） |
| ts:0-7（8 核） | 11.6 / 33.1 | 101 / 74.6 | 127（71） |

4 核以上索引不再变快（SQLite 单写者）。`added` 方式（每请求带约 9000 个 blob 名）这一轮数据与我同时进行的接口压测重叠，不作结论；
在空闲机器上单独复测（8 核，c1，iterations 3）：added 19.3 ms 对 checkpoint 11.8 ms，刚建完索引时 25.9 对 11.1 ms。

真实 HTTP 服务 + 本地假模型（`tools/baseline/fake-index-memory.sh openidea <标签>`：建索引 → gdb 调 `malloc_trim(0)` → 重启复用索引）：
建索引 130–146 s（CPU 110–129 s），峰值 RSS 815–822 MB，建完不回落；`malloc_trim(0)` 后约 595 MB，重启加载 6.7–6.8 s、453 MB，
检索后 480–487 MB。对照：mimalloc 峰值 978–995 MB、检索后 590 MB（不采纳）；`MALLOC_ARENA_MAX=2` 峰值 641 MB 但建索引 CPU 227 s（不采纳）；
`MALLOC_MMAP_THRESHOLD_=131072` 无效。

### malloc_trim（oce-alloc，2026-12-08）
`tools/baseline/fake-index-memory.sh openidea <标签>`（`SETTLE_SECS=15`），trim / 原版交替各 2 次：建完索引 15 秒后 RSS
826/819 → 586/593 MB，建索引峰值 822/814 → 734/749 MB，建索引 117.5/110.0 → 122.9/111.2 s、CPU 95.3/94.4 → 103.7/94.5 s（噪声范围内），
重启后 453 MB、检索 p50 13–14 ms 两版相同。`OCE_MALLOC_TRIM_INTERVAL_SECS=0` 可关闭。

## 第三轮优化 opt3（2026-12-08）
codex 审阅 1–8 项全部实现（见 `docs/rust-rewrite-plan.md` §9.6）。`run-scaling-ab.sh /data/oce-bench/results/opt3-ab-scaling 3
base=<8ae71ef oce-perf> opt3=<opt3 oce-perf> --limits "ts:0-1 ts:0-7" --corpora "cc-switch openidea" --conc "1 8" --iterations 2`，
交替各 3 次中位数（p50 / p95 / p99 ms, qps）：

| 限制 | 语料 | 并发 | 方式 | base | opt3 |
|---|---|---|---|---|---|
| ts:0-1 | cc-switch | 8 | added | 88.5 / 185.2 / 199.8, 100.4 | 86.1 / 103.4 / 113.2, 117.5 |
| ts:0-1 | cc-switch | 8 | checkpoint | 85.1 / 117.8 / 187.5, 112.3 | 83.3 / 98.4 / 122.7, 133.0 |
| ts:0-1 | openidea | 8 | added | 297.3 / 512.0 / 597.0, 26.0 | 199.6 / 308.9 / 380.4, 37.3 |
| ts:0-1 | openidea | 8 | checkpoint | 205.5 / 401.0 / 476.9, 35.0 | 189.2 / 274.7 / 278.8, 43.8 |
| ts:0-7 | cc-switch | 8 | added | 10.9 / 86.0 / 93.4, 251.5 | 10.2 / 77.8 / 85.4, 296.7 |
| ts:0-7 | cc-switch | 8 | checkpoint | 8.5 / 79.8 / 87.2, 334.5 | 9.3 / 79.2 / 85.1, 328.2 |
| ts:0-7 | openidea | 8 | added | 101.0 / 189.8 / 201.8, 73.8 | 89.8 / 105.7 / 118.4, 99.2 |
| ts:0-7 | openidea | 8 | checkpoint | 84.0 / 104.4 / 106.6, 117.4 | 83.0 / 101.4 / 103.9, 120.8 |
| ts:0-1 | openidea | 1 | checkpoint | 12.2 / 83.1 / 85.0, 28.6 | 12.9 / 80.0 / 81.0, 29.9 |
| ts:0-7 | openidea | 1 | checkpoint | 9.5 / 64.9 / 68.4, 54.3 | 8.5 / 67.0 / 70.1, 54.5 |

索引（中位数 s）：ts:0-1 cc-switch 13.1 → 12.1、openidea 115.1 → 112.5；ts:0-7 cc-switch 8.1 → 7.9、openidea 81.4 → 79.1。

内存（`fake-index-memory.sh openidea`，真实服务 + 本地假模型，base/opt3 交替各 2 次）：建索引 94.9/100.3 → 94.9/94.6 s，
峰值 737/791 → 705/700 MB，建完 15 秒后 604/618 → 544/542 MB，重启后 453 → 405 MB，检索后 487/481 → 432/434 MB。

## 第四轮优化 opt4（2026-12-09）
见 `docs/rust-rewrite-plan.md` §9.7。`run-scaling-ab.sh ... 2 base=<opt3 oce-perf> opt4c=<opt4 oce-perf> --limits "ts:0-1 ts:0-7"
--corpora "cc-switch openidea" --conc "1 8" --iterations 2`（交替各 2 次中位数，p50 / p95 / p99 ms, qps）：

| 限制 | 语料 | 并发 | 方式 | opt3 | opt4 |
|---|---|---|---|---|---|
| ts:0-1 | cc-switch | 8 | checkpoint | 85.3 / 105.8 / 181.3, 115.1 | 89.8 / 142.0 / 188.0, 100.5 |
| ts:0-1 | openidea | 8 | added | 248.0 / 376.8 / 434.6, 31.6 | 216.2 / 344.5 / 382.5, 32.5 |
| ts:0-1 | openidea | 8 | checkpoint | 190.6 / 292.5 / 302.7, 41.6 | 197.9 / 294.4 / 299.4, 41.0 |
| ts:0-7 | cc-switch | 1 | checkpoint | 4.1 / 45.5 / 67.3, 118.3 | 4.7 / 56.6 / 72.9, 92.5 |
| ts:0-7 | cc-switch | 8 | checkpoint | 11.8 / 84.8 / 92.1, 254.7 | 12.7 / 86.1 / 92.6, 230.6 |
| ts:0-7 | openidea | 1 | checkpoint | 10.4 / 68.5 / 80.6, 44.3 | 9.1 / 68.8 / 73.9, 47.7 |
| ts:0-7 | openidea | 8 | added | 99.8 / 179.1 / 194.1, 75.7 | 94.2 / 142.7 / 176.7, 82.2 |
| ts:0-7 | openidea | 8 | checkpoint | 85.6 / 105.3 / 139.7, 110.8 | 87.2 / 137.1 / 168.6, 101.5 |

开关对照（同一份 cc-switch 索引、8 核、交替 2 轮，qps added / checkpoint）：opt4 默认 c1 104–118 / 106–109、c8 219–233 / 242–274；
`OCE_VECTOR_CONTENT_RESIDENT=on` c1 82–111 / 111–138、c8 231–232 / 269–281；opt3 c1 90–94 / 99–120、c8 201–276 / 277–278。
f16 本身开销在噪声内；正文回读改为扫描线程内同步完成之前，不常驻模式单并发约 −20–25%、8 并发约 −15–20%。

内存（openidea，`fake-index-memory.sh`）：重启后 405 → 195 MB，检索后 434 → 230–245 MB，建完 547–570 → 303–313 MB，
峰值 691–757 → 477–499 MB，启动加载 5.1–6.8 → 3.1–3.2 s，数据目录 632 → 633 MB；建索引耗时不变。

## 第五轮 opt5（2026-12-09）
见 `docs/rust-rewrite-plan.md` §9.8。`oce-perf index --batch 32`，8 核，opt4 与 opt5 交替各 2 次（墙钟 s，括号内为 `cw_commit` 累计）：

| 语料 / 上传并发 | opt4 | opt5 |
|---|---|---|
| openidea / 1 | 85.6 (30.5)、83.5 (29.3) | 68.3 (11.9)、70.2 (13.0) |
| openidea / 4 | 58.3 (36.3)、63.9 (44.4) | 57.1 (29.2)、54.6 (25.4) |
| cc-switch / 1 | 8.3 (1.3)、7.9 (1.4) | 7.1 (0.6)、7.0 (0.8) |

HTTP（openidea 7432 blob，8 核，单并发，p50，ms）：服务端 `codebase_retrieval_elapsed_ms` added 11.5 → 7.0、checkpoint 9.0 → 7.0、
checkpoint + 20 个新增 12.0 → 9.0；端到端 added 16.8 → 12.3、checkpoint 11.8 → 10.0。
`fake-index-memory.sh openidea`：建索引 113.8 → 98.9 s，重启后 195 / 195 MB，检索后 244 / 245 MB，数据目录 632 / 632 MB。
