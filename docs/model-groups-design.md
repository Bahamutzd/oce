# 模型分组与渠道负载均衡（设计）

2026-12-10。用户需求原话：「添加一个分组功能，一个分组是一个模型类，只能启用一个单独的分组也就是模型类，对应的都是一个模型
然后有不同的渠道和不同的凭证，然后每个渠道可以单独设置限制，根据限制进行负载均衡」；「每组里的每个渠道也要能单独设置模型，
不同渠道的模型名称不一致」。

## 1. 概念

| 概念 | 存储 | 说明 |
|---|---|---|
| 模型分组（模型类） | 新表 `model_groups` | 一个分组 = 一个模型类，如「Qwen3-Embedding-0.6B，1024 维」。只支持 `embed`、`rerank`（`GROUP_KINDS`）；chat 三类仍按单条凭据工作。 |
| 渠道 | 现有表 `model_credentials` 的一行，`group_id` 指向分组 | 同一模型在某个平台、某个密钥上的调用入口。每个渠道有自己的接口地址、**模型名**（各平台写法不同，如 `Qwen3-Embedding-0.6B` / `Qwen/Qwen3-Embedding-0.6B`）、密钥、超时与限制。 |

- 每种 kind 同一时间**最多启用一个分组**（应用层事务 + 数据库部分唯一索引 `ux_model_groups_one_active` 兜底）。
- 有启用分组时，运行时只在组内渠道间负载均衡与故障切换，**绝不跨组**：嵌入换模型会让已有索引失效；重排虽无状态，也同样按组管理。
- 没有启用分组时保持原行为：在**未归组**（`group_id IS NULL`）的启用凭据里取 priority 最小的一条，没有再回落环境变量。
- 启用的分组里没有可用渠道时报 `ServiceNotReady`（「分组 X 没有可用渠道」），**不**静默回落到单条凭据或环境变量（防止换了模型）。

## 2. 字段归属

组级字段决定**结果**，必须整组一致；渠道级字段决定**怎么调用**。

| 层级 | embed | rerank |
|---|---|---|
| 分组 | `model`（模型类标识，决定默认查询指令与缓存键）、`dimensions`（必填，须等于 `MILVUS_DENSE_DIM`）、`max_input_chars`、`input_overlap_chars`（长文本切段，影响池化后的向量）、`query_instruction`（空 = 按 `model` 推导默认值） | `model`（决定默认重排指令与缓存键）、`top_n`、`min_score` |
| 渠道 | `endpoint`、`model`、`api_key`、`provider`、`status`、`priority`、`query_priority`（检索优先级）、`purpose`（用途：all / query / index）、`timeout_seconds`、`rate_limit`（RPM）、`tpm_limit`（TPM）、`max_concurrency`、`max_batch_size`（单请求条数）、`max_batch_chars` | `endpoint`、`model`、`api_key`、`provider`、`status`、`priority`、`timeout_seconds`、`rate_limit`（RPM）、`tpm_limit`（TPM）、`max_concurrency`、`max_batch_size`（单请求最多文档数，超出则拆成多次请求） |

渠道上的 `dimensions`、`max_input_chars`、`input_overlap_chars`、`top_n`、`min_score` 在分组模式下**不生效**（以分组为准）；
管理接口在渠道加入嵌入分组时校验：渠道若填了 `dimensions` 必须等于分组的维度。

### 2.1 分组模式下各参数的取值（无值时的回落）

| 参数 | 取值顺序 |
|---|---|
| 嵌入维度 | 分组 `dimensions`（必须有，且等于 `MILVUS_DENSE_DIM`，否则 `ServiceNotReady`） |
| 切段 `max_input_chars` / `input_overlap_chars` | 分组 → 环境变量 |
| 查询指令 | 分组 `query_instruction`（非空）→ 环境变量 `EMBED_QUERY_INSTRUCTION`（非空）→ `default_query_instruction(分组 model)` |
| 非对称 input_type | 环境变量 → `default_input_types(分组 model)` |
| 重排 `top_n` / `min_score` | 分组 → 环境变量 |
| 重排指令 | 环境变量 `RERANK_INSTRUCT`（非空）→ `default_rerank_instruction(分组 model)` |
| 渠道超时 | 渠道 `timeout_seconds` |
| 渠道 `max_batch_size` / `max_batch_chars` | 渠道 → 环境变量（重排的 `max_batch_size` 为空 = 不拆分） |
| 渠道 `max_concurrency` | 渠道 → 嵌入：环境变量 `EMBED_MAX_CONCURRENCY`；重排：不限 |
| 渠道 `tpm_limit` / `rate_limit` | 渠道；**空或 0 = 不限**，不回落环境变量（环境变量里的 `EMBED_TPM_LIMIT` 是给环境变量那个渠道配的，套到别的平台会误限速） |
| 代理、score_precision、缓存、char_budget | 环境变量（全局） |

## 3. 数据库

迁移 `0005_model_groups.sql`（SQLite 与 PostgreSQL 各一份，已写好）：

- `model_groups(id, kind, name, model, status DEFAULT 'disabled', dimensions, max_input_chars, input_overlap_chars,
  query_instruction, top_n, min_score, note, created_at, updated_at, UNIQUE(kind, name))`；
- `CREATE UNIQUE INDEX ux_model_groups_one_active ON model_groups (kind) WHERE status = 'active'`；
- `model_credentials` 加 `group_id`（外键，可空）与 `max_concurrency`，索引 `(group_id, status, priority)`。

迁移 `0006_query_priority.sql`：`model_credentials` 加 `query_priority`（可空；空 = 与 `priority` 相同，见 §5.3）。
迁移 `0007_channel_purpose.sql`：`model_credentials` 加 `purpose TEXT NOT NULL DEFAULT 'all'`（`all` / `query` / `index`，见 §5.3）。

## 4. 存储（`oce-credentials`，实现 `oce-core::credentials` 的契约）

- `CredentialResolver::resolve_active`：SQL 加 `AND group_id IS NULL`（只看未归组的凭据）。
- `CredentialResolver::resolve_active_group(kind)`：取该 kind 下 status='active' 的分组；渠道 = `group_id = 分组 id AND status='active'
  AND endpoint IS NOT NULL AND model IS NOT NULL`，按 `priority, id` 升序；`ActiveCredential` 填全（含 name、priority、rate_limit、
  max_concurrency、group_id）。
- `CredentialAdminStore`：create / update / duplicate 读写 `group_id`、`max_concurrency`、`query_priority`、`purpose`；PATCH 时 `group_id = Some(0)` 表示置空，
  `query_priority = Some(0)` 表示清空（创建时 0 同样视为不设置）；`purpose` 不在 `CHANNEL_PURPOSES` 里 → 422（`body.purpose`）。
  启用嵌入分组时（注入了 `dense_dim`）除「至少一个可用渠道」外，还要求检索与建索引两条路径各自至少有一个可用渠道。
  `group_id` 指向的分组必须存在且 kind 与凭据相同，否则 `OceError::Validation`（422）。
- `ModelGroupAdminStore`（新 trait，同一个 `SqlCredentialStore` 实现）：
  - `list_groups`：按 kind、id 排序，带 `channel_count` / `active_channel_count`；
  - `create_group`：kind 不在 `GROUP_KINDS` 或 status 非法 → `Validation`；同名 → `CredentialConflict`；以 `status=active` 创建等同于创建后启用；
  - `update_group`：`status` 改为 `active` 时走与 `activate_group` 相同的事务；
  - `activate_group`：**一个事务里**先把同 kind 其它分组置 `disabled`，再置本组 `active`；违反部分唯一索引（并发启用）→ `CredentialConflict`；
  - `delete_group`：组内还有渠道 → `CredentialConflict`（不级联、不解绑）。
- SQLite 与 PostgreSQL 两种方言都要覆盖测试（PG 用 `OCE_TEST_PG_URL` 门控，测试机有 PG16）。

## 5. 运行时（`oce-providers`）

### 5.1 装配

- `CredentialConfiguredEmbedder::build`：先 `resolve_active_group("embed")`；有分组 → 构建**渠道池嵌入器**；没有 → 原单条逻辑不变。
- `CredentialConfiguredReranker::build`：同理（`RERANK_ENABLED=false` 时仍是 `NoopReranker`）。
- reload（热加载）时重建，渠道运行时状态（冷却、令牌桶、计数）随之重置。
- 每个渠道的用量按自己的 `credential_id` 记账（`token_usage_metrics.credential_id` 能看出请求落在哪个渠道）。

### 5.2 每个渠道的限制（真正执行，进程内计数）

| 限制 | 语义 |
|---|---|
| `max_concurrency` | 同时在途的 HTTP 请求数上限（含等待响应的时间）。 |
| `rate_limit`（RPM） | 每分钟请求数：**60 秒滑动窗口精确计数**（另加 1 秒余量抵消发出与到达的时差），任意 60 秒内的 HTTP 尝试数不超过上限；**每次 HTTP 尝试**都计 1 次，未发出就取消的会撤销。 |
| `tpm_limit`（TPM） | 每分钟 token：嵌入复用 `EmbedThrottle`（预估→结算→校准、429 拥塞代）；重排按字符估算 token、同样用 60 秒滑动窗口，有用量返回时按实际值修正窗口里的那一条。单个请求超过整个上限时只在窗口为空时放行。 |
| 检索预留 | 建索引路径对每个渠道的 RPM / TPM 最多用到上限的 90%（预留 max(1, 10%)），检索路径可用满 100%：大仓库建索引时检索不会因额度耗尽而失败。 |
| `max_batch_size` | 嵌入：单请求最多条数（与 `max_batch_chars` 一起决定从共享队列里取多少）；重排：单请求最多文档数，超过则拆成多次并发请求，合并后再统一应用 `min_score` 与 `top_n`（Qwen3-Reranker 等逐文档打分，拆分不改变分数）。 |

服务模式多进程时各进程分别计数（与现有 `EmbedThrottle` 一致），文档里写明「多进程时按进程数折算限制」。

### 5.3 选渠道（负载均衡）

1. 按 `priority` 升序分层（主备）。「不可用」指该层所有渠道都在冷却、或 RPM/TPM 额度用尽：
   - 建索引路径：主层渠道只是**并发占满**时不溢出到下一层，等主层空出名额（主层免费、备用层收费的场景不会被批量请求打到备用层）；
   - 检索路径：延迟优先，主层并发占满时可以临时借用下一层。
   同一 priority 的渠道之间按限制成比例分摊；想让两个渠道一起分担就设成相同 priority，想要「主 + 备」就设成不同 priority。
   **检索与建索引分开分层**：嵌入渠道可以另设 `query_priority`（检索优先级），检索路径（`embed_query`）按它分层，
   建索引路径（`embed_documents`）仍按 `priority`；未设置时两者相同。典型用法：检索走低延迟的收费渠道
   （`query_priority` 小）、建索引走免费渠道（`priority` 小），两边互为备用——检索主渠道不可用时查询落到免费渠道，
   免费渠道全部不可用时建索引才用收费渠道（并发占满不算不可用，见上）。同层内的顺序与轮询不受影响。
   **用途**（`purpose`）：`query` = 只参与检索、`index` = 只参与建索引、`all`（默认）= 都参与。不参与某条路径的渠道
   不进入那条路径的分层，也不计入它的渠道数（放弃次数、每个渠道试一次）、时间份额与整轮超时，因此永远不会成为那条路径的备用。
   两条路径各自至少要有一个渠道，否则构建渠道池时报 `ServiceNotReady`（热加载失败、保留旧配置）。
   重排只在检索时调用，按 `priority` 分层，不读 `query_priority` 与 `purpose`。
2. 同层内只考虑「现在就能放行」的渠道：不在冷却、有空闲并发名额、RPM 桶有令牌、TPM 能放行本次预估 token。
3. 同层多个可放行时按**剩余额度比例**选：`score = min(空闲并发/并发上限, RPM 余量/RPM 容量, TPM 余量/TPM 容量)`（不限的维度记 1.0），
   取最大者；并列时轮询。这样请求量会自然按各渠道的限制成比例分摊。
4. 所有层都没有可放行的渠道：
   - 建索引路径（`embed_documents`）：等到最早可能放行的时刻（冷却结束、令牌补足、并发名额释放的通知），再重新选；
   - 检索路径（`embed_query`、`rerank`）：最多等 2 秒；超过就按失败处理（嵌入报错 / 重排降级为融合顺序），不把一次检索拖住。

### 5.4 失败与切换

| 结果 | 处理 |
|---|---|
| 429 | 该渠道冷却：有 `Retry-After` 按它（上限 60 秒），否则 2、4、8…秒（上限 60 秒）；通知其 TPM 节流器（拥塞代）；本次请求立即换渠道重试。 |
| 5xx、408、超时、连接失败 | 冷却 1、2、4…秒（上限 30 秒）；换渠道重试。 |
| 401、403、404 | 冷却 300 秒并记一条 WARN（渠道名，不含密钥）；换渠道重试。 |
| 其它 4xx（400、413、422…） | 请求本身的问题，不换渠道，直接返回错误（与现在一致）。 |
| 成功 | 清零该渠道的连续失败计数。 |

放弃条件：
- 建索引路径：同一批非 429 失败累计 `max(3, 2×渠道数)` 次放弃；429 不计入次数，但单批从首次 429 起等待超过 180 秒放弃（对应现在的耐心重试约 2.5 分钟）。
- 检索路径：每个渠道最多尝试一次（只有一个渠道时允许再试 1 次），总耗时不超过渠道超时。
- 维度不符、条数不符、响应格式错误：视为该渠道故障（冷却 + 换渠道），并记 WARN。

### 5.5 嵌入渠道池的分批

- 先按**分组**的切段参数把输入切成段（与现在相同），得到带序号的段列表放进共享队列；
- 调度循环：选出渠道后，按**该渠道**的 `max_batch_size` / `max_batch_chars` 从队首取一批、发请求；成功后按序号写回；
  失败则整批放回队首、按 5.4 处理；
- 总在途 = 各渠道并发上限之和（每个渠道各自的信号量）；
- 最后按序号组装、对多段输入按权重池化（与现在相同）。结果顺序与渠道无关。

### 5.6 查询嵌入与重排

- 查询缓存与 single-flight 放在**池**这一层，缓存键用分组 `model` + 维度 + 文本（与渠道无关）。
- 重排结果缓存同理，键里的模型用分组 `model`。
- `OpenAIReranker` 拆出一个返回 `OceResult` 的「发一次请求、拿到 (index, score)」方法，池在组内切换；全部渠道失败才降级为融合顺序（不缓存）。

### 5.7 运行时统计

`oce-core` 增加 `ChannelRuntimeStats`（渠道 id、kind、分组 id、名称、请求数、成功、429、失败、在途、冷却剩余秒数、token 数），
渠道池提供 `channel_stats()`；管理接口 `GET /admin/model-groups/runtime` 返回 `{"channels": [...]}`，面板在分组卡片里显示。

## 6. 管理接口（`oce-app` + `oce-server`）

| 方法与路径 | 说明 |
|---|---|
| `GET /admin/model-groups` | `{"groups": [ModelGroupRecord…]}` |
| `POST /admin/model-groups` | 201，返回记录；校验 kind ∈ `GROUP_KINDS`；embed 必须给 `dimensions` |
| `PATCH /admin/model-groups/{group_id}` | 部分更新；`status=active` 走启用校验 |
| `DELETE /admin/model-groups/{group_id}` | 204；组内还有渠道 409 |
| `POST /admin/model-groups/{group_id}/activate` | 启用（同 kind 其它分组自动停用）。校验：embed 的 `dimensions` 等于 `MILVUS_DENSE_DIM`；组内至少一个启用且 endpoint、model 非空的渠道；否则 422。**不自动热加载**（与凭据一致），面板启用后自动调用 `/admin/credentials/reload`。 |
| `GET /admin/model-groups/runtime` | `{"channels": [ChannelRuntimeStats…]}` |
| `/admin/credentials*` | 请求与响应增加 `group_id`、`max_concurrency`、`query_priority`、`purpose`；`group_id=0` 表示移出分组，`query_priority=0` 表示清空，`purpose` 只接受 all / query / index；加入分组时校验 kind 一致、嵌入维度一致 |
| `POST /admin/credentials/reload` | 不变；`pool_size` 改为嵌入实际渠道数（单条模式仍为 1） |

错误码沿用现有映射：`Validation` → 422、`CredentialConflict` → 409、`NotFound` → 404。

## 7. 管理面板（oce-admin，上游 `github.com/oce-ai/oce-admin`，Vue 3 + Vite + Element Plus）

「凭据」页：
- 顶部新增「模型分组」区：按 嵌入 / 重排 分两栏，每个分组一张卡片：名称、模型类、维度或 Top N、状态（启用中 / 已停用）、渠道数；
  操作：启用、停用、编辑、删除（有渠道时禁用并提示）、添加渠道（打开凭据对话框并预填 kind 与分组）。
  卡片里列出组内渠道（名称、平台、模型名、优先级、限制摘要、运行时统计：请求 / 429 / 失败 / 在途 / 冷却）。
- 分组对话框：类型、名称、模型类、维度（嵌入）、最大输入字符数与重叠（嵌入）、查询指令（嵌入）、Top N 与最低分数（重排）、备注。
- 凭据（渠道）对话框：新增「所属分组」（只列同类型分组 + 不分组）与「限制」区：速率限制（RPM）、TPM 限制、并发上限、
  最大批大小（重排显示为「单次最多文档数」）、批量字符数（嵌入）。选了嵌入分组时不显示单个「优先级」，改为「检索优先级」「建索引优先级」两个数字框（留空 = 这条路径不用）。
- 分组卡片里嵌入渠道的每一行直接带「检索」「建索引」两个数字框：数字越小越优先、相同则按限额分摊、留空 = 不用；
  失焦 / 回车 / 步进按钮后防抖保存并热加载。换算（`site/src/channelPriorities.js`）：建索引 = `priority`，
  检索 = `query_priority`（空则同 `priority`），留空 = `purpose` 不含该路径；改建索引时若检索优先级为空，先把检索的当前值固定下来；
  两条路径不能都留空（应停用渠道），也不能清空某条路径的最后一个启用渠道。
- 凭据表格增加「所属分组」列。
- 启用 / 停用分组后自动热加载并提示结果。文案中英两套（沿用现有 i18n）。

## 8. 测试与验证

- 存储：SQLite + PG 的分组 CRUD、只启用一个分组（含并发启用）、删除有渠道的分组被拒、`resolve_active` 不再返回已归组的凭据、
  `resolve_active_group` 的渠道过滤与排序、凭据 `group_id` 的写入 / 置空 / kind 校验。
- 运行时（本地 mock HTTP 服务）：两个渠道按限制成比例分摊；RPM / TPM / 并发上限被遵守；429、5xx、超时、401 时切换与冷却；
  所有渠道限流时建索引等待、检索快速失败；结果顺序不受渠道影响；重排按 `max_batch_size` 拆分后结果与不拆分一致；
  单渠道分组与单条凭据结果一致；没有分组时行为逐位不变（现有测试全部通过）。
- 管理接口：路由、校验与错误码、运行时统计。
- 集成：测试机上起真实服务，用 mock 渠道模拟 429 / 故障；再用真实模型（moark + 硅基流动）跑 flask / cc-switch，确认得分与单条凭据一致。
- 上线：先备份数据库，升级二进制与面板，把线上 #1（moark 嵌入）、#2（硅基流动重排）迁入分组，热加载，真实检索验证。
