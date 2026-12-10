# 真实模型评测（Python 版 vs Rust 版）

用真实嵌入/重排模型对跑两份基准（flask、cc-switch，各 100 题），结果作为检索质量优化的基线。
最终采用**硅基流动在线服务**：嵌入 `Qwen/Qwen3-Embedding-0.6B`（1024 维）、重排 `Qwen/Qwen3-Reranker-0.6B`。
凭据在测试机 `/data/oce-bench/oce-secrets/siliconflow.env`（600 权限），脚本只引用该路径，不含任何密钥。
另接入了 **moark（模力方舟）**：同名模型 `Qwen3-Embedding-0.6B` / `Qwen3-Reranker-0.6B`，凭据 `/data/oce-bench/oce-secrets/moark.env`
（变量 `MOARK_API_KEY`），对应 `profile-moark-*.toml`。`run-realmodel.sh` 会加载 `oce-secrets/*.env` 全部文件，用哪把 key 由 profile 的
`api_key_env` 决定。

## 文件
- `profile-embed.toml` / `profile-rerank.toml`：bench profile（rerank 关/开）。端点、模型、维度写在 profile 里
  （profile 对同名环境变量权威覆盖），密钥走 `api_key_env`。其余与 `local.toml` 同口径：
  top_k=30、final_select_k=10、rrf_k=60、查询分解与意图分类关闭；另 `RETRIEVAL_INTENT_PROVIDER_ENABLED=false`，LLM 重排/改写默认关。
- `profile-moark-embed.toml` / `profile-moark-rerank.toml`：moark，参数与上面完全相同（嵌入并发 4、每批 16）；
  `profile-moark8-embed.toml`：并发 8、每批 32，用来看 moark 的吞吐上限。
- `profile-xfyun-embed.toml` / `profile-xfyun-rerank.toml`：讯飞 MaaS 的 Qwen3-Embedding-8B（`xop3qwen8bembedding`，1024 维），
  rerank 仍用硅基流动 `Qwen3-Reranker-0.6B`（只换嵌入模型），其余参数同上。凭据 `oce-secrets/xfyun.env`（变量 `XFYUN_API_KEY`）。
  模型名不含 `qwen3-embedding`，OCE 不会自动加查询指令，由同名 `profile-xfyun-*.env` 显式设置 `EMBED_QUERY_INSTRUCTION`
  （与 0.6B 的默认指令相同）。平台限流：约 20 QPS、20 并发、约 140 万 token/分（429 的 `error.code` 分别为 11202 / 11203 / 11210），
  单请求「条数 × 维度」受其内部 4 MB 消息上限约束（1024 维约 180 条）。
- `run-realmodel.sh <python|rust> <repo> <mode> [out]`：单组评测（端口 19087，`OCE_PORT` 可改，两组并行时错开），
  `mode` 取 `profile-<mode>.toml`，同目录若有 `profile-<mode>.env` 会在启动服务前载入（profile 表达不了的环境变量）；
  mode 可带 `@变体` 后缀（如 `moark25-rerank@top25`），只换 profile，索引按 `@` 前的部分复用。Python 走
  `oce bench serve --profile`，Rust 用 `bench-env.py` 生成同一组环境变量直接拉起（`OCE_BIN` 可指定二进制）；采样 RSS/CPU，
  bench 输出逐行带时间戳，summary 里分出建索引耗时/峰值内存与检索阶段。以 `embed` 结尾的 mode 清空数据目录重建索引
  （`/data/oce-bench/work/real-<impl>-<repo>[-<前缀>]`），以 `rerank` 结尾的 mode `--reuse-index` 复用同前缀的索引。
- `profile-moark25-embed.toml` / `profile-moark25-rerank.toml`：moark 每批 25 条（moark 单请求 ≤25 条免费、≥26 条整笔计费，
  重排的 documents 数同理）；`profile-moark25-rerank@top30.toml` / `@top25.toml`：候选数实验，rerank 经 `rerank-proxy.py` 转发。
- `rerank-proxy.py <上游根地址> <端口> <日志.jsonl>`：记录型转发代理，逐条记下 OCE 实际送出的文档数/条数、计费量与
  `x-inference-cost`，用来核对每次重排送了多少候选、按条数分档的平台收了多少钱。结果见 `docs/rust-rewrite-plan.md` §9.12。
- `datasets/openidea-retrieval-benchmark.jsonl`：openidea 大仓库的 30 道中文抽查题（每题只标一个主文件，非正式基准），
  同步到测试机 `oce-py/bench/datasets/` 后即可 `run-realmodel.sh rust openidea embed`。
- `probe-embed-limits.py <base_url> <model> <api_key_env>`：探测 OpenAI 兼容嵌入服务的单请求条数/长度上限，以及 4/8/16 并发
  各持续 40 秒的吞吐与 429（输入取 openidea 源码片段）。`--extra '{"input_type": "passage"}'` 附加请求字段（非对称模型），
  `--batches` / `--lengths` / `--conc` 调整探测项。NVIDIA 凭据在测试机 `oce-secrets/nvidia.env`（变量 `NVIDIA_API_KEY`）。
- `run-all.sh [impl...]`：顺序跑全部 8 组（一次一组，避免互抢 CPU）。`collect.py` 汇总表；`analyze.py <repo>` 按类别对比并列差异题。
- `results-detail.md`：本次汇总表 + 两基准的类别对比 + 两版 Top-1 不同的题。
- `local-llama/`：先前尝试的**本地 llama.cpp 方案**（已弃用，见文末），保留脚本供离线复现。

## 复现
```bash
/root/.claude/bench-sync.sh <本目录> /data/oce-bench          # 同步到测试机 /data/oce-bench/realmodel
/root/.claude/bench-ssh.sh 'cd /data/oce-bench; nohup bash realmodel/run-all.sh > /tmp/real-all.log 2>&1 &'
/root/.claude/bench-ssh.sh 'python3 /data/oce-bench/realmodel/collect.py; python3 /data/oce-bench/realmodel/analyze.py flask'
```
结果目录 `/data/oce-bench/results/real-<impl>-<repo>-<mode>/{summary.json,runs/*.json,server.log}`。

## 结果（硅基流动 Qwen3-Embedding-0.6B / Qwen3-Reranker-0.6B，8 核测试机，评测时有其它 agent 共用机器）
耗时 = 本组整次评测（embed 组含上传+嵌入+100 题；rerank 组复用索引，仅 100 题）。p50/p95 为服务端检索耗时。

| 基准 | 实现 | rerank | score_pct | top1 | nDCG 合计 | 耗时(s) | p50(ms) | p95(ms) | 峰值 RSS(MB) | 错误 |
|---|---|---|---|---|---|---|---|---|---|---|
| flask | Rust | 关 | 73.43 | 68 | 78.87 | 22.3 | 74 | 102 | 55.8 | 0 |
| flask | Python | 关 | 71.43 | 66 | 76.86 | 224.6 | 1390 | 4512 | 348.3 | 2 |
| flask | Rust | 开 | 79.87 | 77 | 82.74 | 48.3 | 452 | 556 | 43.9 | 0 |
| flask | Python | 开 | 79.21 | 77 | 81.41 | 195.8 | 1544 | 4786 | 324.2 | 1 |
| cc-switch | Rust | 关 | 64.62 | 58 | 71.24 | 104.5 | 85 | 100 | 174.3 | 0 |
| cc-switch | Python | 关 | 61.08 | 53 | 69.15 | 2572.5 | 20483 | 29803 | 887.1 | 0 |
| cc-switch | Rust | 开 | 68.55 | 63 | 74.10 | 57.2 | 536 | 649 | 164.2 | 0 |
| cc-switch | Python | 开 | 68.39 | 65 | 71.77 | 2145.0 | 19791 | 26280 | 829.6 | 0 |

对照：确定性替身模型下 Rust flask 为 48.1、cc-switch 为 28.2（真实模型把基线抬高约 +25 / +36 分）。
全程无 429，嵌入并发 4、批 16 未触发限流，无需降并发。

## 分析
1. **得分**：两版同口径下基本持平，Rust 在不开 rerank 时略高（flask +2.0、cc-switch +3.5），开 rerank 后几乎抹平
   （flask +0.7、cc-switch +0.2）。rerank 带来 flask +6.4/+8.4、cc-switch +3.9/+7.3 分，是目前最大的单项收益。
   单次运行、100 题，±2 分内的差异不应当作结论。
2. **Python 的 flask 差距有一部分是错误造成的**：Python 版 3 道题（Q76、Q81、Q49）返回 HTTP 500，原因是
   `sqlite3.OperationalError: cannot commit transaction - SQL statements in progress`（检索路径开写事务，Rust 版已在
   commit 549dfb8 改为只读路径）。这几题恰是 Rust 答对的题，去掉后两版 flask 差距基本消失。
   另外 Python 在 cc-switch 上 `batch-upload` 同样偶发 500（同一错误），连续 3 次评测里前 2 次在上传阶段失败，第 3 次才跑通——
   本表 Python cc-switch 数据来自该次成功运行。
3. **类别差异（cc-switch，不开 rerank）**：Rust 的 call_chain Top-1 10 对 6、file_exact_match nDCG 7.62 对 6.52、
   component_location 5 对 4，明显更好；Python 仅 configuration_lookup nDCG 略高。开 rerank 后 Rust 在 file_exact_match
   （9 对 6）、api_usage（nDCG 7.14 对 5.51）仍领先，但 symbol_location（5 对 9）、configuration_lookup（5 对 7）落后——
   这两类题的期望文件与同名/邻近文件（`config.rs` vs `commands/config.rs`、`src/lib/api/profiles.ts` vs `commands/profile.rs`）争位，
   Qwen3-Reranker 对它们打分接近，次序在两版之间随融合细节翻转。
4. **典型失败题**（两版共同）：file_exact_match 在 flask 不开 rerank 仅 2/10（如 Q01「包配置文件」期望 `pyproject.toml`，
   召回的全是 `src/flask/*.py`）、cross_language 在 flask 开 rerank 仍仅 3-4/10、cc-switch 的 api_usage/semantic_feature
   Top-1 偏低——这些是纯检索质量问题，与实现无关，应作为后续优化的重点（文件名/路径通道、配置类文件召回、跨语言配对）。
5. **rerank 空结果**：Rust cc-switch Q60、Python cc-switch Q02 在 rerank 开启时返回空列表（候选分数全部低于
   `RERANK_MIN_SCORE=0.05` 被过滤）。建议：全部过滤时回退到重排前顺序。
6. **可能的两版差异来源**：切块（Python tree-sitter 与 Rust 切块的边界/大小不同，flask 题中 Q91/Q93 这类
   sansio README 与 blueprints 争位即由此引起）、RRF 融合与路径通道的权重/去重细节、重排候选的字符预算截断（两版均有
   「Rerank char budget 32000 exceeded; sending N/30 candidates」，被截掉的候选直接失去机会）。
7. **耗时与内存**：Rust 检索 p50 74–85 ms（不重排），Python 1.4 s（flask）/20 s（cc-switch）；cc-switch 上 Python 一次
   100 题需 37–43 分钟，Rust 9 秒（不含索引）。Python 在 cc-switch 的检索耗时随库规模急剧增长，服务端 CPU 近 1 核满载
   （2340 CPU 秒），重排开关对它几乎无影响，说明瓶颈在检索本身而非模型调用。峰值 RSS：Rust 44–174 MB，Python 324–887 MB。
   重排使 Rust p50 从约 80 ms 升到 450–540 ms，即在线重排的网络往返占主导。

## 本地 llama.cpp 方案（已弃用）的经验
曾在测试机编译 llama.cpp（`/data/oce-bench/llama.cpp/build/bin/llama-server`，GitHub 直连极慢，是经 gh-proxy.com 取的 tarball）
并从 ModelScope 下载了 GGUF（`/data/oce-bench/models/`：Qwen3-Embedding-0.6B-Q8_0、bge-reranker-v2-m3-Q8_0、
bge-small-en-v1.5-Q8_0、jina-reranker-v1-{tiny,turbo}-en、jina-reranker-v2-base-multilingual；hf-mirror 的大文件走 xethub，仅 ~1KB/s，ModelScope 约 8MB/s）。
结论：测试机与其它任务共享 CPU，Qwen3-Embedding-0.6B 仅约 40 token/s，flask 都要数小时、cc-switch 不可行；
改用 bge-small（约 500 token/s）可行，但 512 token 上下文需限制 `EMBED_MAX_INPUT_CHARS`，且 jina v1 重排打分区分度差。
llama-server 接受 OCE 请求体里的 `dimensions` 字段（忽略之，不报错）；其 `/v1/rerank` 返回原始 logit（可为负），
需 sigmoid 代理（`local-llama/rerank_proxy.py`）才能配合 `RERANK_MIN_SCORE`。这一路只留下 Rust flask 的两组数据
（测试机 `results/local-bge-rust-flask-{embed,rerank}`，bge-small 54.2 分、加 jina-turbo 重排 55.0 分、重排 p50 17.5 s），不作为基线。所有 llama-server / 代理进程已按 PID 关闭。

## 质量优化实验
检索质量改进（嵌入/重排任务指令、重排预算、词面通道等）的消融表见 `quality-experiments.md`；
评测用 `run-quality.sh`（可指定二进制、复用索引）与 `qcmp.py`（按类别对比）。
