# 检索质量实验（真实模型：硅基流动 Qwen3-Embedding-0.6B / Qwen3-Reranker-0.6B）

口径：与 `README.md` 的基线相同——flask / cc-switch 各 100 题，score_pct = Top-1 与 nDCG@10 各半；
top_k=30、final_select_k=10、rrf_k=60、查询分解与意图分类关闭、LLM 重排/改写默认关。
所有实验在同一份已建好的索引上复用（`run-quality.sh <tag> <repo> reuse`，索引只由基线构建），
区别只在检索/重排阶段；单格数据 = `score_pct (top1 / nDCG合计)`。
工具：`run-quality.sh`（跑 norerank + rerank 两组）、`qcmp.py`（按类别对比、列出 Top-1 变化的题）。

**噪声**：同一配置重复运行，开 rerank 的波动在 ±0.2（加了任务指令以后）至 ±0.7（基线配置）；不开 rerank 完全确定。
并发跑两组评测会触发硅基流动 429（rerank 请求被降级为检索顺序）——本次因此对并行跑出的 g 系列只作定性参考，
采纳依据（base/a1/c1/d1/f 系列）均为串行或无 429 日志的运行。

## 一、最终结果（f1 = 采纳 3 项改动后的默认配置）

| 基准 | rerank | 基线（Rust） | 最终 f1 | 提升 | BCE（同模型、关 LLM） |
|---|---|---|---|---|---|
| flask | 关 | 73.43 (68 / 78.87) | **79.02** (75 / 83.03) | +5.6 | 68.4 |
| flask | 开 | 80.60 (78 / 83.21) | **86.91** (84 / 89.81) | +6.3 | — |
| cc-switch | 关 | 64.62 (58 / 71.24) | **70.14** (65 / 75.27) | +5.5 | ≈63.5 |
| cc-switch | 开 | 68.54 (63 / 74.08) | **77.58** (74 / 81.16) | +9.0 | — |

（基线开 rerank 另一次运行为 79.87 / 68.55，见 README；本表取同一脚本同口径的重跑值。）
检索延迟（服务端 p50 / p95）：关 rerank 约 95 / 100 ms（flask）、105 / 180 ms（cc-switch）；开 rerank 约 690 / 900 ms，
与基线持平（rerank 网络往返占主导，本轮改动不增加请求数）。

按类别（开 rerank，基线 -> 最终；Top-1 题数 / nDCG 合计，每类 10 题）：

| 类别 | flask Top-1 | flask nDCG | cc-switch Top-1 | cc-switch nDCG |
|---|---|---|---|---|
| api_usage | 9 -> 10 | 9.39 -> 9.76 | 5 -> 7 | 7.14 -> 7.54 |
| architecture_understanding | 9 -> 10 | 9.38 -> 9.80 | 7 -> 7 | 7.63 -> 8.06 |
| call_chain | 9 -> 9 | 9.01 -> 8.95 | 6 -> 7 | 6.48 -> 6.30 |
| component_location | 9 -> 9 | 9.27 -> 9.30 | 7 -> 9 | 8.06 -> 9.63 |
| configuration_lookup | 9 -> 8 | 9.00 -> 9.26 | 5 -> 8 | 6.76 -> 8.63 |
| cross_language | 3 -> 5 | 4.29 -> 7.00 | 8 -> 8 | 7.59 -> 8.26 |
| error_handling | 9 -> 10 | 9.39 -> 9.86 | 6 -> 8 | 6.63 -> 8.82 |
| file_exact_match | 5 -> 7 | 6.02 -> 7.63 | 9 -> 9 | 9.50 -> 9.00 |
| semantic_feature | 9 -> 7 | 9.49 -> 8.62 | 5 -> 7 | 6.25 -> 7.96 |
| symbol_location | 7 -> 9 | 7.96 -> 9.63 | 5 -> 4 | 8.02 -> 6.95 |

退步的类别（flask semantic_feature、cc-switch symbol_location）多为「实现文件 vs 同名调用方/聚合入口」并列的歧义题，
排序在新指令下换了边，数量小（1–2 题），未做针对性规则。

## 二、消融总表

| 标签 | 配置（在上一行基础上，除非说明） | flask 关 | flask 开 | cc-switch 关 | cc-switch 开 | 结论 |
|---|---|---|---|---|---|---|
| base | 基线 | 73.43 (68/78.87) | 80.60 (78/83.21) | 64.62 (58/71.24) | 68.54 (63/74.08) | — |
| a1 | #1 回退修复 + #2 按候选均分截短（词面关） | 同基线 | 79.37 (76/82.75) | 同基线 | 69.09 (65/73.18) | 无指令时在噪声内；见 f2 的同配置 A/B |
| c1 | + 嵌入查询指令（Qwen3-Embedding 的 `Instruct: ...\nQuery: `） | **79.03** (75/83.06) | 80.21 (76/84.42) | **70.19** (65/75.38) | 68.59 (63/74.19) | **采纳**：关 rerank +5.6/+5.6，开 rerank 持平 |
| d6 | + 重排指令 i1（Qwen3-Reranker `instruction`） | 79.02 | **83.89** (80/87.78) | 70.14 | **77.26** (74/80.51) | **采纳**：开 rerank +3.6/+9.4 |
| i2 | 重排指令 i2（仅改措辞，见下） | — | **86.31** (83/89.62) | — | 76.91 (73/80.82) | 采纳 i2（两基准均值最高） |
| i3 | i2 + 「优先实现文件而非文档/测试/示例」 | — | 84.86 | — | 76.35 | 劣于 i2 |
| i4 | 简短指令 | — | 83.42 | — | 72.89 | 劣于 i2 |
| f1 | 最终默认（c1 + i2 + #1/#2） | 79.02 | 86.91 (84/89.81) | 70.14 | 77.58 (74/81.16) | 最终 |
| f2 | f1，但字符预算改回旧的顺序截断（A/B 验证 #2） | 79.02 | 83.14 (81/85.28) | 70.11 | 72.85 (69/76.70) | #2 在同配置下 +3.8 / +4.7 |
| f4 | f1，嵌入指令换成更短措辞 | 77.45 | 85.99 | 69.83 | 75.56 | 劣于默认指令 |
| f5 | f1，嵌入指令改成「定义/实现」措辞 | 77.40 | 86.50 | 70.17 | 76.77 | 劣于默认指令 |

词面（BM25）通道（`oce-lexical`，`RETRIEVAL_LEXICAL_*`）的各变体：

| 标签 | 配置 | flask 关 | flask 开 | cc-switch 关 | cc-switch 开 | 结论 |
|---|---|---|---|---|---|---|
| b1 | 无嵌入指令；词面权重 1.0，含 CJK 二元组 | 76.91 (72/81.82) | 80.06 | 62.85 | 69.17 | 关 rerank 一升一降 |
| d2 | 有指令；词面权重 1.0 | 76.87 | 77.98 | 65.90 | 70.67 | 两基准关 rerank 均下降（-2.2 / -4.3） |
| d3 | 同 d2，去掉 CJK 二元组 | 76.85 | 78.05 | 65.32 | 67.16 | 无改善，说明问题不在 CJK |
| d4 | 同 d2，词面命中先乘源码优先先验 | 79.60 | 78.85 | 66.41 | 70.06 | cc-switch 关 rerank -3.8 |
| e1 | 权重 0.3 + 源码先验 | 81.01 (77/85.03) | 80.22 | 68.72 | 70.31 | flask +2.0 / cc-switch -1.5 |
| e2 | 只用「像代码」的查询词（复合标识符、文件名） | 79.12 | 79.57 | 69.04 | 68.11 | 无增益 |
| f3 | 最终配置上开词面（权重 0.3 + 源码先验） | 81.01 (77/85.03) | 86.86 | 68.72 (62/75.44) | 77.82 (74/81.64) | 关 rerank flask +2.0 / cc-switch -1.4；开 rerank 持平 |

**结论**：词面通道两份基准不同向（关 rerank 时 flask 受益、cc-switch 受损；开 rerank 时持平），不满足
「两份都不变差且至少一份显著提升」，**默认关闭**（`RETRIEVAL_LEXICAL_ENABLED=false`），代码与开关保留。
原因分析：评测问题全是中文描述、代码是英文，查询里能作为词面线索的只有零星标识符；
其余词项（`flask`、`provider` 这类仓库通用词）在 BM25 下把大量非目标 chunk 拉进融合列表，挤占 dense 的位置。
词面通道的开销：服务端 p50 +≈5 ms、p95 +≈6 ms（cc-switch，约 1 万 chunk 的内存倒排；首次查询或 chunk 变化后惰性重建一次，
重建用 `(COUNT, MAX(id))` 指纹判定，分词结果按 content_hash 缓存）。

## 三、被否决 / 无效的实验

| 标签 | 配置 | flask 关 | flask 开 | cc-switch 关 | cc-switch 开 | 结论 |
|---|---|---|---|---|---|---|
| d5 | 所有查询都走路径通道（不只文件名意图） | 65.56 | 67.36 | 61.72 | 63.14 | 大幅变差，否决 |
| g1 | `RERANK_TOP_N=20`、`FINAL_SELECT_K=20` | 79.03 | 86.91 | 70.14 | 77.74 | 无变化（前 10 个文件不变） |
| g3 | `MAX_CHUNKS_PER_PATH=1` | 79.02 | 86.26 | 70.26 | 77.59 | 无变化 |
| g4 | `RERANK_MIN_SCORE=0` | 79.02 | 86.35 | 70.14 | 76.99 | 无变化 |
| g2 | `DEFAULT_TOP_K=50`（重排候选 50） | 79.02 | 86.35 | 70.26 | 76.25 | 无增益 |
| g5 | `RRF_K=20` | 79.02 | 86.91 | 70.26 | 77.64 | 无变化 |
| h1 | LLM 查询改写（Qwen2.5-7B-Instruct） | 79.03 | 86.37 | 70.07 | 75.82 | 未见增益（延迟也未变化，疑似改写未生效，未深究）；不开启 |

（g 系列为并行跑，含少量 429 降级，仅作定性参考：整体表明在加了指令的配置下这些旋钮已近饱和。）

重排指令文本（i1–i4 的 `RERANK_INSTRUCT`）：
- i1：`Given a natural language question about a source code repository, judge whether the document (a code snippet with its file path) implements or answers it`
- i2（采纳）：`Given a question about a software repository, find the source file or code snippet that defines or implements what is being asked about`
- i3：i1 + `. Prefer implementation source files over documentation, tests and examples`
- i4：`Judge whether the document is the code file or snippet in the repository that the query is looking for`

## 四、未做 / 未采纳

- #3 词面通道：已实现，默认关（见上）。
- #4 文件定位类（manifest 先验）：flask file_exact_match 关 rerank 2/10，仍受限于「描述性中文问句 + 英文文件名」，
  意图规则在这类问句上不触发路径通道（d5 证明强行全开路径通道有害）；开 rerank 后该类别 Top-1 由 5/10 升到 7/10，
  剩余失败多为 `py.typed`、`uv.lock` 这类疑似被源码过滤器排除的非源码文件，属索引范围问题而非排序先验。未加 manifest 硬规则。
- #5 嵌入文本加祖先上下文：需要在 chunk 落库时记录祖先签名（改 `Chunk`/迁移，与 chunk agent 的改动冲突面大），本轮未做。
- #6 同名文件争位：开 rerank 后 symbol_location/configuration_lookup 已明显改善；其余为定义与调用方并列的歧义题。
- #7 LLM 改写：见 h1，未开启。

## 五、第二轮：嵌入结构上下文（cAST）与中文问题查英文代码（quality2）

口径同前（硅基流动 Qwen3-Embedding-0.6B / Qwen3-Reranker-0.6B，flask / cc-switch 各 100 题，top_k=30、final_select_k=10、
意图分类关闭）。本轮在新分支上重跑了基线：二进制 = 当时的 `rust/rewrite`，数据目录重新建索引。
评测进程一律 `taskset -c 0-3`，串行执行（无 429）。单格 = `score_pct (top1 / nDCG合计)`。

### 5.1 基线复核（q2base）与最终默认（q2fin，含本轮全部改动、新开关全部关闭）

| 标签 | flask 关 | flask 开 | cc-switch 关 | cc-switch 开 |
|---|---|---|---|---|
| q2base（改动前二进制） | 79.03 (75/83.06) | 86.35 (83/89.69) | 70.06 (65/75.11) | 76.87 (73/80.75) |
| q2fin（改动后、开关全关） | 79.03 (75/83.06) | 86.93 (84/89.86) | 70.22 (65/75.44) | 76.89 (73/80.79) |

关 rerank 两组与基线一致（嵌入文本逐字节不变）；差异在已知噪声内。

### 5.2 实验一：嵌入文本加入结构上下文（Scope 行）

实现：`oce-chunk` 的 `CastChunker` 以块首行的 tree-sitter 祖先链（带 `body` 且带 `name`/`type`/`declarator` 字段的节点，
取其首行签名，最多 4 层、单层 100 字符）生成 `class Flask(App) > def wsgi_app(...)`；`MarkdownChunker` 生成标题路径。
上下文跟随出现位置：`Chunk.scope` → `ChunkRef.scope` → `blob_chunks.scope`（迁移 `0003_blob_chunks_scope.sql`，SQLite/PG 各一份，
PG 已在测试机实跑）→ `LocatedChunk.scope` → `embedding_text()` 变为 `File: path\nScope: ...\n\n正文`。
开关 `CHUNK_SCOPE_ENABLED`（`ChunkingSettings.scope_enabled`），**默认关闭**；关闭时 `embedding_text` 与基线逐字节相同。

| 标签 | 配置 | flask 关 | flask 开 | cc-switch 关 | cc-switch 开 |
|---|---|---|---|---|---|
| q2scope | 所有块带完整作用域链（flask 562 块中 98 块有 scope） | 78.20 (74/82.41) | 86.32 (83/89.65) | 68.71 (63/74.42) | 74.47 (70/78.95) |
| q2cont | 只给「块首行不是定义头」的续块加 scope（被切开的长函数后半段） | 78.26 | 86.91 | 68.70 | 74.98 |
| 对照 q2base | 无 scope | 79.03 | 86.35 | 70.06 | 76.87 |

结论：**不采纳为默认**。关 rerank 两份基准都下降 0.8–1.4，cc-switch 开 rerank 下降 1.9–2.4；只给续块加 scope 同样下降，
说明是方向性问题而非噪声——`class X` 这类前缀被同类的所有方法共享，拉近了同类块之间的相似度、稀释了方法自身语义，
而本基准的失败题主要是「实现 vs 同名/相邻文件」争位，不是缺少上下文。重排候选未加 scope 行（向量库 payload 不含 scope，
需改 `oce-vector`，且嵌入侧已无收益，未做）。代码、迁移、开关保留，供更长/更碎的代码库或别的嵌入模型再测
（q2cont 的「只给续块」模式在最终代码里已删除，只保留完整作用域链）。

### 5.3 实验二：中文问题查英文代码

**先查明「LLM 改写没生效」的原因**：不是管线问题。`run-quality.sh` 里写死 `LLM_API_KEY=sk-unused`，Qwen2.5-7B 请求返回 401，
`QueryRewriter` 失败时只打 `warn` 并退回原查询——所以 h1 既无增益也无延迟变化。用
`QENV="... LLM_API_KEY=@EMBED_API_KEY"`（引用同一把硅基流动 key，不落盘不打印）后改写真正生效（p50 +0.5–0.8 s）。
管线默认策略（意图关闭时按 FEATURE）本就允许改写，无需改动。

**重要发现——「cross_language」类不是翻译问题**：该类题（flask 10、cc-switch 10 题）全是「前端 + 后端 / 视图 + 模板 / 实现 + 配套 SQL」
这种需要同时命中**多个不同语言文件**的问题，失败原因是只召回了一侧语言的文件。所有方案对该类别的 Top-1/nDCG 几乎不变
（fTH 对 q2fin：flask 关 6→6、开 5→6，cc-switch 关 10→9、开 8→8），收益来自 api_usage / configuration_lookup / call_chain 等类别。

#### 5.3.1 方案与结果（均在同一份索引上复用；rerank 关/开）

| 标签 | 方案 | flask 关 | flask 开 | cc-switch 关 | cc-switch 开 | 结论 |
|---|---|---|---|---|---|---|
| h2 | 原「expand」改写（文件名/英文关键词/功能描述 3 变体，key 修好后） | 71.29 | 84.40 | 66.98 | 75.95 | 明显变差：文件名猜测变体污染召回 |
| t1 | 新「translate」：英文句 + 标识符猜测两路融合 | 80.64 | 84.56 | 68.91 | 77.52 | 关 rerank 有增益，开 rerank flask -1.8 |
| t3 | t1 + 词面（BM25）通道使用译文 | 77.65 | — | — | — | 词面再次变差（-2.6），中止 |
| t2 | 只保留英文句（丢掉标识符猜测） | 79.76 | 86.39 | 71.54 | 77.86 | 优于 t1：小模型猜的标识符是噪声 |
| fT | 最终提示词（单行输出）+ 默认重排查询 | 80.04 | 86.92 | 72.05 | 74.74 | 关 rerank 稳定增益；cc-switch 开 rerank -2.2 |
| **fTH** | fT + 重排查询附上英文译句（`原问题\n译句`） | **80.72** (77/84.44) | **87.09** (84/90.18) | **72.04** (67/77.08) | **77.89** (74/81.77) | **四组均不低于 q2fin 基线** |

（t1–t3 在 q2scope 索引上跑，与同索引的无改写结果比较；fT/fTH 在 q2fin 索引上跑，与 q2fin 比较。同一方案重复运行的 LLM 输出有波动：
t1 与 t4 两次关 rerank 同配置相差 0.8；开 rerank 一格的波动可到 ±2。因此依据是 fTH「四组同向」而不是单格数值，且只有单次运行。）

fTH 对 q2fin 基线：flask 关 +1.7、flask 开 +0.2、cc-switch 关 +1.8、cc-switch 开 +1.0；
按类别（关 rerank）：api_usage（flask top1 8→9、cc-switch 1→3）、call_chain（flask 7→9）、configuration_lookup（cc-switch 5→6，nDCG +1.1）提升，
architecture_understanding（cc-switch 6→5）与 error_handling / symbol_location（flask 各 -1）小幅回落。
重排查询附译句的单独收益：t4（译句 + 标识符，提示重排）flask 开 88.15 对 t1 的 84.56，cc-switch 开 76.95 对 77.52（噪声内），fTH 对 fT：cc-switch 开 +3.1、flask 开 +0.2。

#### 5.3.2 实现与开关（默认全部关闭）

- `RETRIEVAL_QUERY_REWRITE_ENABLED=true` + 新增 `RETRIEVAL_QUERY_REWRITE_MODE=translate`（`expand` 为原行为，默认）。
- translate 模式：**纯 ASCII 问题不调用 LLM**（英文问题零额外延迟）；含非 ASCII 的问题调用一次 `Qwen/Qwen2.5-7B-Instruct`
  （硅基流动免费模型，temperature 0，单行输出），译句作为第二路 dense 查询（`search_batch` 一次扫描）与原查询 RRF 融合
  （权重 `query_facet_weight`），同时附在重排查询后。提示词（`prompts.rs::TRANSLATE_PROMPT_TEMPLATE`）只描述任务与输出格式，不含任何基准题内容。
- 词面通道开启时，查询词 = 原查询 + 改写（实验显示词面通道无增益，默认仍关）。
- `query_rewrite_mode` 未加入热更新白名单（白名单与 Python 契约固定 27 项）。
- 运行评测时用 `QENV="RETRIEVAL_QUERY_REWRITE_ENABLED=true RETRIEVAL_QUERY_REWRITE_MODE=translate LLM_API_KEY=@EMBED_API_KEY"`。

#### 5.3.3 延迟与成本（服务端 p50 / p95，ms）

| 配置 | flask 关 | cc-switch 关 | flask 开 | cc-switch 开 |
|---|---|---|---|---|
| 基线（q2fin） | 78 / 122 | 83 / 128 | 637 / 802 | 649 / 806 |
| expand 改写（h2） | 819 / 2983 | 699 / 2222 | 1500 / 2695 | 1484 / 3099 |
| translate + 重排提示（fTH） | 550 / 2021 | 541 / 4020 | 1173 / 4172 | 1192 / 3913 |

translate 每个中文请求新增一次 LLM 往返：p50 约 +0.45–0.55 s，p95 约 +2–4 s（受硅基流动共享账号负载影响，尾部抖动大）；
ASCII 问题不受影响。LLM 失败时静默退回原查询（warn 日志），请求不会失败。

**取舍**：translate 在四组上均不退步、两组关 rerank 提升约 +1.7–1.8，代价是每个非英文请求 +0.5 s（p50）/ +2–4 s（p95）与一次免费模型调用；
收益量级（+1–2 分）接近单次评测噪声，所以**不设为默认**，作为可选开关提供：延迟敏感场景保持关闭，
「中文提问、英文代码库、不开 rerank」场景建议开启。

### 5.4 未做 / 后续
- cross_language（多文件跨语言覆盖）：需要「按语言/目录多样化」的选择器或多子问题拆分，与翻译无关，本轮未做。
- 文档侧扩展（为每个 chunk 生成英文说明）：索引期每块一次 LLM 调用（flask 约 560 块、cc-switch 约 1 万块），
  成本与索引时长不成比例，且 5.3 已显示查询侧翻译上限只有 +1–2 分，未实验。
- 中英双语标识符拆分/同义扩展（不依赖 LLM）：词面通道（含译文）已两次验证无增益，未再单独实现。
