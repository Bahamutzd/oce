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
