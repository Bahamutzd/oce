**优化机会**
优先处理反复整表加载、上传期间的重复内容表示，以及规则匹配器的常驻开销。它们比继续优化 SHA256 更值得投入。

以下结论来自 Rust 源码及 Python 参考实现的只读对照。未修改文件，未运行会写入状态库或构建产物的同步、测试和构建命令。你列出的在途修复均视为已完成，不再列为优化项。下文数值是容量估算或建议的 A/B 验证目标，不是新增实测，彼此存在重叠，不能相加。

有两个重要前提：

- `WorkspaceContext` **没有常驻保存完整 `WorkspaceSnapshot`**，普通磁盘文件全文也没有常驻于 context。因此，不能直接把 80.2 MB 解释为“缓存了 82 MB 文件内容”。
- 80.2 MB 不是默认并发调整和 `trim_now()` 完成后的新基线。应先测新基线，再判断剩余 RSS 来自活跃对象、SQLite、线程、正则缓存还是分配器保留。

### 1. 消除同步和检索中的重复整表物化

**位置：**[context.rs:940](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/context.rs:940) `Core::retrieve`；[context.rs:522](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/context.rs:522) `reconcile_paths`；[context.rs:627](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/context.rs:627) `plan_sync`；[state.rs:171](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/state.rs:171) `load_snapshot`。

**现状与问题：**已有 checkpoint 的检索仍然加载完整快照，复制所有 present 文件的 blob 名并排序，最终却给 HTTP 请求传空的 `added_blobs`。普通文件增量对账结束时也会返回完整快照，而 `sync_paths` 立即丢弃它。按当前正常分支计算，全量同步约有四次全清单读取，普通增量同步约五次，包含快照和 `FileRow` 列表的构造。若数据库中有大量 `explicit` 暂存内容，快照还会读取这些全文。

**具体改法：**

- 检索先读取 `generation`、`synced_generation`、`checkpoint_id`；同步状态有效且 checkpoint 存在时，直接调用检索 API，不读取 `files`。
- 仿照现有 `reconcile_inner()`，增加不返回快照的私有增量对账入口；公开 `reconcile_paths()` 仍保留原返回行为。
- 对普通增量对账，用 `path = ?` 和主键支持的前缀范围查询读取受影响记录，不构造全仓快照。
- 为同步规划、上传元数据、删除确认分别提供窄投影查询。可以评估用 SQL `EXCEPT` 实现当前/已提交 blob 集合差，但必须保留集合语义和排序。

**预期收益：**8960 文件的一份完整快照属于数 MB 量级。已有 checkpoint 的检索可消除约 **4–7 MB 临时对象**；延迟可先以减少 **10–50 ms** 为验证目标，但不能据此保证含服务端的 100 ms 一定降到多少。增量同步的瞬时清单占用可下降数 MB。注意，缩窄增量对账后，整体同步规划仍可能扫描全表，不能直接宣称整个增量同步变成 `O(k)`。

**风险与兼容性：**不改表结构和 HTTP 契约。必须保留 `NULL`、空字符串、排序、`explicit` 内容、已提交删除项的语义；不要顺便引入跨操作的长期清单缓存，否则 Python 交替写库后可能读到陈旧状态。

**验证方法：**统计每次操作的 SQL 行数及 `WorkspaceSnapshot` 构造次数；验证有效 checkpoint 检索不再读取 `files`。用 Python→Rust→Python 的真实交替操作比较各表内容，并覆盖新增、修改、删除、暂存内容和失败重试。

### 2. 给规则匹配器建立内存预算，并消除重复构建

**位置：**[ignore.rs:326](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/ignore.rs:326) `RuleLayer`；[ignore.rs:361](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/ignore.rs:361) `compile`；[ignore.rs:510](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/ignore.rs:510) `ignores`；[indexer.rs:471](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/indexer.rs:471) `ignore_matcher`；[context.rs:280](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/context.rs:280) `matcher`。

**现状与问题：**每个规则层同时保存正则源字符串及懒编译后的 `RegexSet`。每次判定还会遍历全部 `.oceignore` 作用域，再遍历全部 `.gitignore` 作用域，即使大部分不属于当前路径祖先。MCP 的 indexer 与 context 各自构造工作区 matcher。

这里不能把重复缓存当作首次就绪 RSS 的既定原因：indexer 的 matcher 是收到事件后才懒构建，首次就绪时可能尚不存在；硬规则和默认规则本来也是进程级共享的。

**具体改法：**首先对 `RegexSetBuilder::dfa_size_limit` 做小预算 A/B，例如 128、256、512 KiB，观察缓存与重新计算的取舍。然后按目录建立作用域索引，只访问路径祖先上的层，仍保持“所有 oce 层优先于所有 git 层、同族深层优先”的顺序。最后让 indexer/context 使用同一个工作区规则版本和共享编译结果，而不是各自扫描和编译。

**预期收益：**这是影响**活跃常驻内存**的候选项，而不仅是同步峰值。简单仓库可能只省几百 KB，复杂规则仓库可能省数 MB 或更多，必须由堆剖析确认。若重复的工作区私有规则占用为 `M`，共享可以避免接近一份编译结构，但线程匹配缓存未必同比下降。作用域索引则把每条路径的作用域筛选从遍历全部规则文件缩为访问祖先层。

**风险与兼容性：****不要直接降低现有 `.size_limit(64 MiB)`。**它是编译上限，不是实际预分配量；当前最终构建失败会得到没有 `set` 的层，改变忽略结果。调整 DFA 缓存预算、共享所有权和作用域索引相对可控，但仍需差分验证。

**验证方法：**分别测首次扫描、首次文件事件、规则热更新后的活跃堆及 RSS。运行现有 Python 规则兼容夹具和 fuzz 夹具，并增加 Unicode 路径、跨家族反选、大量兄弟目录及复杂规则集。

### 3. 缩短上传原文与完整 JSON 的重叠生命周期

**位置：**[context.rs:904](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/context.rs:904) `upload_one_batch`；[http.rs:149](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/http.rs:149) `batch_upload`；[http.rs:66](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/http.rs:66) `post_text`。

**现状与问题：**当前已按批读取内容，`BlobBody` 也是借用字段，没有先把全文复制进 `Value`，这部分做法正确。但完整 `Vec<BlobUpload>` 与 `serde_json::to_string()` 产生的 JSON 同时存在，而且上传原文一直保留到 HTTP 返回。在服务端同步嵌入、请求长时间等待时，这种重叠会持续很久。

**具体改法：**先做低风险的生命周期优化：增加内部拥有批次所有权的发送路径，预先保留响应校验需要的 blob 名，序列化完成后释放原文，再等待 HTTP。对 JSON 缓冲按合理估算预留容量，减少扩容。只有峰值仍明显时，才继续评估固定小缓冲的 JSON 流式编码；不能直接改成未经验证的 chunked 传输，且应保持既有长度和重试行为。

**预期收益：**默认并发为 2 后，接近满批时原文约占 **4 MiB**，JSON 还会因转义及容量余量更大。提前释放原文可减少 HTTP 等待期约 **4 MB 活跃对象**，但**不自动消除序列化瞬间的峰值**。预分配或进一步流式化可再争取数 MB 峰值收益；首次同步的总耗时预计变化不大。

**风险与兼容性：**维持现有 Python 一致的批次计量方式，即路径和内容的 UTF-8 字节数，以及最多 1000 个的边界，不把 JSON 转义后的长度悄悄改成新规则。必须保留上传前重新计算 blob 名、上传结果集合校验和失败停止语义。

**验证方法：**用接近满批的源码、反斜杠/引号密集文本及多字节文本，测构建 JSON 时和服务器延迟响应时的活跃堆。检查请求字段、批次边界、响应缺项/重复项以及中途失败。

### 4. 减少清单中的重复路径、字符串和中间容器

**位置：**[models.rs:53](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/models.rs:53) `FileRecord`；[models.rs:125](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/models.rs:125) `WorkspaceSnapshot`；[context.rs:435](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/context.rs:435) `reconcile_inner`。

**现状与问题：**快照的 `BTreeMap` 键与 `FileRecord.path` 各保存一份路径；对账又构造 `records`、两份拥有路径的 `HashSet`，并将待读取的 `ScannedFile` 克隆到 `owned`。此外，常见的 `"filesystem"`、状态及两个 blob 名也产生许多独立分配。

`Option<String>::None` 本身不分配堆内存，不能把这些空字段算成一份份字符串全文。

**具体改法：**保留公开快照和 JSON 输出表示，内部同步改用紧凑的清单行或有序 `Vec`；路径集合借用扫描结果或保存整数索引；哈希函数接收已有条目的引用/索引，不再克隆 `ScannedFile`。内部来源字段可以使用枚举并为未知值保留原样回退。全量扫描结果本来已经排序，可评估与数据库有序行归并，而非再建立多份拥有字符串的集合。

**预期收益：**可先以全量对账峰值减少 **2–5 MB** 为目标，与第 1 项有重叠。作为尺度，8960 个 64 字节 blob 名的字符区只有约 **0.55 MiB**；因此，单纯压缩某一个字段不可能解释或解决几十 MB RSS。

**风险与兼容性：**内部容器变换不应改变对外排序、`FileRecord` 字段类型和数据库字符串。不要为紧凑表示引入更严格的数据库校验，或丢失 Python 写入值。这里主要优化峰值和分配次数，不是删除一个实际上不存在的常驻快照。

**验证方法：**比较对象分配次数、峰值活跃堆和完整快照输出；用长路径、大量小文件、暂存内容及全量修改场景检查生命周期和结果一致性。

### 5. 收窄 SQLite 无效更新，再按实际用量调页缓存

**位置：**[state.rs:104](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/state.rs:104) `new`；[state.rs:291](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/state.rs:291) `apply_file_changes`；[state.rs:365](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/state.rs:365) `commit_sync`；[state.rs:234](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/state.rs:234) `load_file_content`。

**现状与问题：**已经有单个长期连接、WAL、`synchronous=NORMAL`、事务和批量 `prepare_cached`，无需重复建议“加事务”。剩余问题是 `commit_sync` 每次匹配全部 present 行更新 committed 名，再匹配全部 filesystem 行清空内容；上传则逐文件准备内容查询。页缓存和 mmap 没有显式配置，实际值尚未测量。

**具体改法：**将提交更新收窄为 `status='present' AND committed_blob_name IS NOT blob_name`，清内容增加 `content IS NOT NULL`，最终值与当前一致。对重复内容查询使用 `prepare_cached`；必要时按批读取内容，但不跨文件读取和 HTTP 持有数据库锁。先采集 `SQLITE_DBSTATUS_CACHE_USED`，再评估连接级 `cache_size=-512` 或 `-1024`，以及空闲期一次性释放 SQLite 缓存。

**预期收益：**对无变化同步和小增量，数据库部分可先以减少 **数十至数百 ms** 为验证目标。条件更新仍需扫描，不能承诺变成常数时间。如果实际页缓存约 2 MiB，减到 0.5–1 MiB 可节省约 **1–1.5 MB/工作区**；实际缓存本来很小时收益就更低。

**风险与兼容性：**不改 DDL。**不能直接跳过所有未变化文件的写入**，因为当前全量对账还会推进这些行的 `generation`，并处理暂存内容。也不能省略成功 outbox、改变 attempts 或合并掉可观察的状态转换。

**验证方法：**比较 `files` 所有字段、meta、outbox 的最终状态和失败中间状态；记录写入行数、WAL 增量、事务耗时和 SQLite 缓存。兼容测试必须包含 Python 留下的 filesystem 暂存内容，不能只检查表名。

### 6. 缩小 MCP 异步运行时，并限制阻塞任务膨胀

**位置：**[mcp_server.rs:518](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/mcp_server.rs:518) `run_mcp_configuration`；[mcp_server.rs:415](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/mcp_server.rs:415) `call_tool`；[indexer.rs:437](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/indexer.rs:437) 检索运行时锁。

**现状与问题：**stdio MCP 使用未指定 worker 数的多线程 Tokio runtime，而主要业务在专门索引线程和 `spawn_blocking` 中。并发工具调用还可能各占一个 blocking 线程，最终排在同一个工作区的同步锁上。

**具体改法：**A/B 比较单异步 worker 与 `current_thread`，保留阻塞工作隔离。并发调用较多时，在进入 `spawn_blocking` 前进行异步排队，避免为等待同一把锁创建大量线程，但必须保留就绪超时和状态返回语义。不要简单把全局 blocking 线程上限设为 1 或 2，stdio 本身也依赖阻塞 I/O。

**预期收益：**正常单工作区静置时，减少的 RSS 更可能是**几百 KB 至数 MB**，不是“线程数 × 栈上限”。线程栈通常按需驻留。并发调用风暴时收益可能明显更大。

glibc arena 可以在同一组中诊断：仅当 `trim_now()` 后仍表现为活跃堆很小、匿名 RSS 很大时，才用启动前的 `MALLOC_ARENA_MAX=2/4` 做对照。其收益可能从零到数十 MB，目前没有证据给出更窄范围；不要先换分配器或在多线程启动后修改环境。

**风险与兼容性：**不改变 MCP schema 和返回结构。主要风险是 stdio 阻塞、关机行为及请求超时变化；arena 过少也可能增加分配锁竞争。

**验证方法：**比较初始化、静置、连续检索、并发调用和退出阶段的线程数、匿名 RSS、活跃堆及 P95/P99。保留 stdin 未关闭时仍能退出的现有行为。

### 7. 将监听事件队列和待处理路径集合变成有界状态

**位置：**[watcher.rs:45](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/watcher.rs:45) 事件通道；[watcher.rs:76](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/watcher.rs:76) 过滤与防抖；[indexer.rs:481](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/indexer.rs:481) `notify_changes`。

**现状与问题：**notify 到消费者使用无界通道，Access 和内部路径在出队后才过滤；CLI watch 的消费者还会直接执行同步，慢上传期间可能积累原始事件。MCP 的 `pending_paths` 也没有规模上限，即使已经排定全量扫描，继续保存逐路径信息通常没有价值。

**具体改法：**将安全、廉价的事件过滤前移到入口，尽早按路径合并。`full_pending=true` 时不再保留冗余路径，但继续维护 generation 屏障。队列或路径数超预算时，记录“需全量重扫”并保证唤醒消费者，而不是阻塞 notify 回调或直接丢事件。溢出恢复还应重建规则视图，以涵盖可能被合并掉的规则变更。

**预期收益：**安静仓库基本没有收益；事件风暴下可以避免**几十 MB 甚至无上限的增长**。例如十万条事件若每条连同路径和分配开销占数百字节，就已是数十 MB，不能只看去重后的文件数。

递归监听还会注册硬忽略目录。若目录非常多，可评估跳过 `.git`、`.oce-client` 子树注册，但必须区分 notify 用户态内存和内核 watch 占用，后者不是进程 RSS。

**风险与兼容性：**这是正确性敏感项。不能无声丢事件，也不能简单停止监听所有软忽略目录，否则可能漏掉反选和规则变化。

**验证方法：**在慢服务端下模拟批量保存、构建输出和大规模目录变化；观察队列高水位、RSS 上界，以及最终清单是否与一次完整扫描一致，并验证 overflow 与 ready 状态不存在竞态。

### 8. 优化扫描 syscall 和读缓冲，谨慎调整哈希并行度

**位置：**[filesystem.rs:62](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/filesystem.rs:62) `iter_files`；[filesystem.rs:148](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/filesystem.rs:148) `read_bytes`；[context.rs:380](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/context.rs:380) `hash_files`。

**现状与问题：**普通文件在忽略判断前就执行 metadata；读取从空 `Vec` 开始增长，每个文件重新分配。哈希使用最多 8 个临时线程，少量文件也可能建线程。实际有效 CPU 配额不一定与报告的逻辑核数一致。

**具体改法：**对已确认的普通文件，先判忽略，再取 metadata；符号链接保留现有分类和 stat 行为。为哈希 worker 复用有界缓冲，或按已知 size 合理预留容量，继续限制最多读取 `max_file_size+1`。A/B 比较 2、4、8 个 hash worker，并为小批量使用串行阈值。去除 `read()` 路径上的重复 UTF-8 验证，但不使用 unsafe 绕过验证。

**预期收益：**忽略文件很多时可减少明显的 stat 数量；普通 8960 文件仓库可先以节省 **几十至一百多 ms** 为扫描目标。哈希/读取优化通常是首次同步 **不足 1 秒量级**的候选，而非几十秒。接近 1 MiB 文件的构造场景中，8→2 个读取 worker 的并行原文上界可下降约 **6 MiB**；openidea 的实际收益取决于文件大小分布。

**风险与兼容性：**保留严格 UTF-8、NUL、大小上限、读后 stat 和上传前复核。若改成分块 UTF-8 验证，必须处理跨缓冲区字符。不要为了减少读取，把上传复核改成仅看 mtime/size。

**验证方法：**分别测大量小文件、接近上限文件、忽略文件占比高的树、热缓存和冷缓存；统计 stat/open/read、分配次数、CPU 时间和节流情况，并核对所有 blob 名与准入结果。

### 9. 远程部署时有限并发 find-missing / blob-status，减少小 JSON 副本

**位置：**[context.rs:665](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/context.rs:665) `wait_ready`；[context.rs:765](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/context.rs:765) find-missing 循环；[http.rs:111](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/http.rs:111) `post`；[http.rs:127](/data/workspace/oce-rust/integ/oce-rs/crates/oce-client/src/http.rs:127) `string_list`。

**现状与问题：**名单已按 1000 分批，但请求串行。小请求经 `json!` 复制字符串到 `Value`，再整体编码；响应先读取文本、解析 `Value`，再复制所需字段。HTTP 则已经通过同一个 `ureq::Agent` 复用连接，并不存在每次请求重建客户端的问题。

**具体改法：**只在远程 RTT 明显时，为独立名单块采用小并发，例如 2；保持分块大小、去重排序、错误选择及轮询 deadline。小请求使用借用式 DTO 直接序列化，响应从拥有的 `Value` 中移动字符串，而不是再复制。保留现有 Python 风格的宽松字段转换，不直接换成更严格的响应 DTO。

**预期收益：**8960 名称对应 9 个请求；并发 2 可将理想网络轮次从 9 降到 5。如果 find-missing 和一次 status 查询都如此，两阶段合计最多节约约 **8 个 RTT**，即 RTT 为 20–100 ms 时约 **0.16–0.8 秒**，不包含服务端处理和争用。本机收益通常很小。普通响应的 JSON 副本优化通常低于 1 MB、低于数 ms，排在最后。

**风险与兼容性：**增加并发可能加剧服务端锁竞争，因此不建议为当前 localhost 基准默认启用。不得改变错误文本、缺失字段行为或 `elapsed_ms` 的计时边界。

**验证方法：**用可控 RTT 的 mock 服务比较串行/并发 2，注入失败块、超时和非标准字段类型；确认本机基准没有回退。

**并行分组**
建议按文件所有权分成四组，同一文件只由一组修改。跨组需要的接口先约定，接入改动由文件所属组完成，不交叉编辑。

| 组 | 独占模块 | 包含事项 |
|---|---|---|
| A：清单与同步核心 | `context`、`state`、`models` | 第 1、4、5 项；第 8 项的哈希调度；第 9 项的名单调度；上传所有权入口接入 |
| B：规则与文件读取 | `ignore`、`filesystem`、`identity` | 第 2 项的缓存预算和作用域索引；第 8 项的扫描及缓冲优化 |
| C：HTTP 与编解码 | `http`、`ports` | 第 3 项；第 9 项的 JSON 优化，保持现有 HTTP 契约 |
| D：MCP 与监听 | `mcp_server`、`indexer`、`watcher` | 第 6、7 项；第 2 项共享规则视图在 indexer 侧的接入 |

第一轮建议先做 **A 的检索快路径/去掉废弃快照、C 的上传生命周期优化、D 的运行时对照**。B 先取得规则内存剖析，再决定是主要投入缓存预算还是作用域索引。

**不建议事项**
- **不再提高上传并发，也不把全部 worker 数直接等于逻辑核数。**已有数据说明上传并发 2→4 没有收益却增加 RSS；客户端 CPU 约 5 秒，无法靠客户端微优化把约 60 秒首次同步降到十几秒。
- **不缓存整仓全文来避免第二次读取。**82 MB 内容加上容器、JSON 和分配器开销，会直接抵消内存目标；重新读取还承担上传一致性校验职责。
- **不优先采用 mmap。**默认单文件上限仅 1 MiB，映射/缺页成本未必优于读取，文件并发截断还引入风险，也不适合当前禁止 unsafe 的约束。
- **不替换 SHA256、改变路径拼接或优先手写 SIMD。**blob 命名是硬契约；当前 `sha2` 依赖已有 CPU 特性检测，先确认热点和实际指令路径，再讨论底层替换。
- **不直接换用 `ignore` crate、不关闭 Unicode 匹配、不按软忽略规则随意裁剪规则发现范围。**这些容易改变当前 Python 兼容判定。
- **不改状态库结构、增加持久索引或辅助表。**现有路径主键已支持精确和范围访问；本轮先减少物化与无效写入。也不使用 `synchronous=OFF`、每轮 `VACUUM` 或强制 WAL 截断来换速度。
- **不盲目更换 allocator 或大幅缩线程栈。**先区分活跃堆、arena、SQLite 和栈驻留；`VmSize` 下降不等于 RSS 下降。
- **不为了省开销删除 MCP 的 pretty JSON 或 `structuredContent`。**两者属于兼容输出。普通工具调用中 rmcp/tracing 的成本没有证据值得优先重写。
- **不优先追求二进制继续缩小。**6.5/8.7 MB 已启用 thin LTO 和 strip，当前瓶颈不支持这一投入。尤其不要直接启用 `panic=abort`，现有监听与索引线程依赖 `catch_unwind` 恢复。

**验证基线**
先在已知修复全部落地后，重新记录 flask/openidea 的首次就绪及静置 RSS。每个优化单独 A/B，不以改前 80.2 MB 累加推算收益。

内存至少分开记录：扫描/哈希峰值、HTTP 长等待期、同步完成后立即及静置 10/60 秒、连续检索后的 RSS；同时采集 `RssAnon`、线程数、活跃堆、SQLite cache used 和监听队列高水位。如果活跃堆下降但 RSS 不降，才进一步检查 arena 和线程缓存。

耗时分别记录无变化同步、单文件增量、已有 checkpoint 检索，以及首次同步中的扫描、数据库、编码和 HTTP 等待阶段。不要用服务端返回的 `elapsed_ms` 代替客户端端到端耗时。

兼容性验收应以**实际 Python/Rust 交替读写同库**为核心，结合现有 blob 名、忽略规则差分、HTTP 契约和 MCP 黄金输出测试。最终优先接纳能在新基线上证明收益、且没有改变这些可观察语义的改动。