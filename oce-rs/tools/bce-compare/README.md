# BCE（Better Context Engine）对照评测

把开源项目 [Better Context Engine](https://github.com/linqiu919/better-context-engine)（Go + PostgreSQL/pgvector，
PolyForm Noncommercial 1.0.0，**仅作非商业评测**）与 OCE 在同一语料、同一题集、同一模型、同一评分口径下比较
速度与准确率。本目录只含脚本；**BCE 源码不入库**（部署在测试机 `/data/oce-bench/bce/src`）。

## 目录与文件
| 文件 | 作用 |
|---|---|
| `common.sh` | 公共变量（端口 18181、库 `bce_eval`、路径） |
| `reset-db.sh` | 重建 `bce_eval` 库并启用 pgvector |
| `start-bce.sh [nollm\|full]` | 启动 BCE（凭据只从 `siliconflow.env` 读入并映射，不打印） |
| `stop-bce.sh` | 按 PID 停 BCE |
| `bce_eval.py` | 评测适配器（需用 OCE venv 的 python，复用 `oce.bench.*`） |
| `run-bce.sh <flask\|cc-switch> [nollm\|full]` | 一键：停→重建库→启→评测→停，结果写 `/data/oce-bench/bce/results/` |
| `summarize.py` | 把结果 JSON 汇总成 Markdown 表 |

测试机布局：`/data/oce-bench/bce/{src,bin/bce-server,goroot,pgvector,run,results,bce-compare}`。
同步脚本：`/root/.claude/bench-sync.sh <本机>/oce-rs/tools/bce-compare /data/oce-bench/bce`。

## 部署步骤（已完成，可复现）
1. 源码：`git clone --depth 1`（测试机直连 GitHub 很慢，实际在本机经代理 clone 后 `bench-sync.sh` 推送）。
2. Go：BCE 要求 Go 1.26，从 `golang.google.cn` 下载 1.26.4 解压到 `/data/oce-bench/bce/goroot`（不动系统）。
3. 前端：BCE 用 `go:embed dist/*` 内嵌控制台；评测不需要 UI，建占位 `src/web/dist/index.html` 即可编译（省掉 npm 构建）。
4. 编译：`PATH=goroot/bin:$PATH GOPROXY=https://goproxy.cn,direct CGO_ENABLED=1 go build -o ../bin/bce-server ./cmd/server`（tree-sitter 需 CGO，gcc 已有；首次约 2 分钟）。
5. PostgreSQL：16 + pgvector。**apt 的 `postgresql-16-pgvector` 只有 0.6.0，缺 `binary_quantize`**
   （BCE 的 sketch 回填报错），故用 `postgresql-server-dev-16` + 源码编译安装 pgvector **v0.8.0**
   （覆盖系统 `vector.so`，其它 PG 测试同样可用）。库 `bce_eval` 属主 `oce`。
6. 无 Redis（`BCE_REDIS_ADDR` 留空）：BCE 的检索缓存只在配置 Redis 时启用，故评测天然无跨请求缓存。

## 协议要点（读源码 `internal/httpapi/ace.go` 所得）
- 鉴权：控制台登录（`POST /api/v1/auth/login` → cookie + `csrf_token`）→ `POST /api/v1/me/ace-token`（带 `X-CSRF-Token`）
  生成个人 token `bce_...`；其后 `Authorization: Bearer`。首次启动由 `BOOTSTRAP_ADMIN_*` 创建管理员。
  **管理员不受 RPM / 每日配额 / 存储上限约束**（`reserveQuota` 对 admin 直接放行），评测用管理员的 token，无需改配额。
- 上传：`POST /blobs/missing {blob_names}` → `{missing}`；`POST /batch-upload {blobs:[{path,content}], project_name}` → `{blob_names}`。
  blob 名 = `sha256(path+content)`（与 OCE 相同）。词法倒排在上传时同步写入（立即可检索），**向量由后台异步补全**。
- checkpoint：无需单独接口。第一次检索带 `blobs.added_blobs=<全部 blob 名>` 且 `checkpoint_id=null`，
  服务端按 blob 集合生成内容寻址的 `ckpt_*` 快照并返回；之后只带 `checkpoint_id`（`added_blobs=[]`）即可（未知则 410）。
  `--send-full-scope` 可改成每题都带全量名单（对齐 OCE harness）。
- 检索：`POST /agents/codebase-retrieval {information_request, blobs, dialog, project_name}` →
  `{formatted_retrieval, checkpoint_id, retrieval_status{degraded,missing_blobs,reranked,broad,cached}}`。
- 索引完成判定：没有对外的“完成”接口。适配器直接查库：所有 `chunks` 均已存在对应 `chunk_vectors`/`hash_vectors`
  （与 BCE 自己的 `BlobsMissingEmbeddings` 同口径），且 chunk 总数连续 3 秒稳定。评测库每次重建，全库统计即本语料。
- 服务端耗时：响应里没有，取自 BCE JSON 日志 `msg="ace search"` 行的 `duration_ms`（逐题按日志偏移对齐）。

## 配置映射（OCE 同条件）
凭据文件变量 → BCE：
| OCE/siliconflow.env | BCE |
|---|---|
| `EMBED_API_KEY` | `MODEL_API_KEY`（嵌入/重排/LLM 共用；重排 key 不同时适配器自动配 `reranker_separate`） |
| `EMBED_ENDPOINT`（去掉 `/embeddings`） | `EMBEDDING_URL`（BCE 自己拼 `/embeddings`、`/rerank`） |
| `EMBED_MODEL` / `EMBED_DIMENSIONS` | `EMBEDDING_MODEL` / `EMBEDDING_DIMENSIONS=1024` |
| `RERANK_MODEL` | `RERANKER_MODEL`（`reranker_enabled=true`，top-k 默认 24） |

**nollm（主对比组，与 OCE 同条件）**——BCE 的 LLM 用在三处：查询扩展/宽泛模式子查询分解（enhancer）、chunk 摘要（summary）、`/prompt-enhancer`。
BCE 的 URL/模型留空会回落到云端默认值，无法“留空关闭”，因此：
- `ENHANCER_URL=http://127.0.0.1:9/v1`（必拒绝端口，查询扩展 ~0ms 失败并退化，日志 `term expand: request failed` 属预期）；
- `SUMMARY_MODEL=none` + 设置项 `summary_budget=0`（关闭 LLM chunk 摘要；**规则式文件描述仍在，BCE 无法关闭**）；
- `/prompt-enhancer` 评测不调用。

**full（参考组）**：`ENHANCER_URL=<硅基流动 /v1>`，`ENHANCER_MODEL=SUMMARY_MODEL=Qwen/Qwen2.5-7B-Instruct`，`summary_budget` 取默认 10。

## 评分方式
- 题集/语料/文件集：`/data/oce-bench/oce-py/bench/datasets/{repo}-retrieval-benchmark.jsonl`、`/data/oce-bench/corpora/{repo}`；
  上传文件集合用 `oce.bench.blobs.iter_source_blobs` + `make_batches`（与 OCE bench 完全相同）。
- BCE 返回 `<codebase_context><file path="..." start_line=.. end_line=..>` XML，而 `oce.bench.scoring.extract_paths` 吃 `Path: xxx` 行。
  适配器 `bce_to_oce_formatted()` 按出现顺序取每个 `<file path>`（`html.unescape`），输出 `Path: <path>` 行，再原样调用
  `oce.bench.scoring.score_query`（Top-1 + nDCG@10，每题 2 分）；去重、glob 匹配等规则都由原函数处理，**评分代码零改动**。
- 汇总直接用 `oce.bench.report.compute_totals/compute_by_category/percentile`，字段名与 RunRecord 对齐
  （`score_pct`、`top1_total`、`ndcg_total`、`by_category`=cat→[题数,top1,ndcg 和]、`latency_ms`、`peak_rss_mb`…），另含 `per_query` 明细。
- 检索严格串行，每题只问一次；延迟为客户端 wall time（`client_*`）与 BCE 自报 `duration_ms`（`server_*`）。
- 峰值内存：后台每 100ms 采样 BCE 进程 `VmRSS`，取与 `VmHWM` 的较大者；另附 PostgreSQL 各进程 RSS 之和（含共享缓冲重复计数，仅量级参考）。
- 索引耗时：`upload_s` 为 `/blobs/missing` + 全部 `/batch-upload`；`index_total_s` 为上传开始到向量全部落库。

## 用法
```bash
/root/.claude/bench-ssh.sh '/data/oce-bench/bce/bce-compare/run-bce.sh flask nollm'
/root/.claude/bench-ssh.sh '/data/oce-bench/bce/bce-compare/run-bce.sh cc-switch full'
python3 summarize.py /data/oce-bench/bce/results/*.json
```
（长任务建议用 `nohup` 放后台，隧道约 2 分钟超时。）

## 已知差异与公平性
1. **5 秒预算降级**：BCE 每次检索在 5s 预算内，重排等步骤超时会降级（`rerank_budget_ms` 约 2.8s，随预算动态）。
   结果里的 `degraded_count/reranked_count/broad_count` 记录降级情况；若 `reranked_count < 题数` 说明有题因网络抖动丢了重排，得分偏低。
2. **跨请求缓存**：无 Redis 则不启用；singleflight 合并只对并发相同请求有效，串行每题一次不受影响。
3. **LLM 关闭不彻底**：规则式文件描述（filedesc）无法关；enhancer 端点指向死端口而非真正禁用（每次检索多一次 ~0ms 失败的 goroutine）。
4. **重排 top-k 与输出预算**：BCE 默认重排候选 24、输出上限 6400 token（`DefaultMaxOutputTokens`）；OCE 的候选数/返回数量不同，
   nDCG 的 top-10 窗口与 BCE 返回的文件数可能不等（BCE 通常返回 ≤10 个文件，同文件多片段合并为一次计分）。
5. **索引粒度**：BCE 用 tree-sitter 方法级 chunk（8 种语言）+ 规则/滑窗回退；OCE 的 chunker 不同，向量数不同，索引耗时与成本不可直接等价比较。
6. **索引耗时受外部 API 限制**：嵌入走硅基流动，耗时含网络与限流波动；对比 OCE 时应在同一时段、同一 API 条件下复跑并取多次中位数。
7. **查询嵌入/重排是网络调用**：延迟主要由硅基流动往返决定，两个系统都包含此项，波动同源。
8. **pgvector 版本**：必须 ≥0.7（binary_quantize）；apt 版 0.6.0 会让 sketch 预筛回填失败。
9. 客户端与 BCE/PG 同机运行（与 OCE bench 同样做法），RSS 只统计 BCE 进程本身，OCE 对比时应只统计其服务进程。
10. 首题延迟含快照（checkpoint）创建，已单独记录 `first_query_ms`；p50/p95 未剔除它。

## BCE 基线结果（2026-12-08，8 核测试机，Qwen3-Embedding-0.6B/1024 维 + Qwen3-Reranker-0.6B）
结果 JSON 在测试机 `/data/oce-bench/bce/results/`。flask / cc-switch 各 100 题；`降级/重排/宽泛` = degraded / reranked / broad 的题数。

| 语料 | 模式 | 得分% | Top-1 | nDCG 和 | 索引总耗时(s) | 上传(s) | 检索 p50/p95(ms) | BCE 峰值 RSS(MB) | 降级/重排/宽泛 | 错误 |
|---|---|---|---|---|---|---|---|---|---|---|
| flask | nollm（主对比） | 68.44 / 68.45 | 60 / 60 | 76.88 / 76.89 | 18.8 / 16.2 | 11.7 / 10.6 | 801/1077、770/981 | 209.7 / 207.8 | 0/100/3 | 0 |
| cc-switch | nollm（主对比） | 64.26 / 62.66 | 60 / 59 | 68.52 / 66.33 | 654.8 / 625.9 | 192.5 / 168.5 | 3126/4679、2584/4409 | 260.5 / 208.6 | 0/75/25、0/78/23 | 0 |
| flask | full（参考，Qwen2.5-7B） | 65.77 | 56 | 75.54 | 34.1 | 9.7 | 710/1400 | 208.7 | 2/100/2 | 0 |
| cc-switch | full（参考） | 57.30 | 52 | 62.59 | 856.1 | 204.0 | 2972/5812 | 301.6 | 0/74/26 | 0 |

（nollm 两个值为两次独立重跑，flask 几乎一致，cc-switch 有 ~1.6 分波动。）

观察：
- **LLM 路径在该模型/题集上反而降分**（flask -2.7、cc-switch -7），full 组仅作参考。
- **cc-switch 索引总耗时 10 分钟以上主要是 BCE 的尾部残留**：约 1% 的 chunk（~190–700 个）向量在上传触发的后台 worker 结束后没人认领，
  要等进程内 10 分钟一次的周期回填（`StartEmbeddingBackfill`）才补齐；复跑两次均复现（99% 向量就绪 ≈ 453s，上传结束后），
  flask 无此现象。对比时建议同时报“上传结束后 99% 向量就绪”（`index.vectors_99pct_after_upload_s`）与“全部完成”。
  期间 BCE 已可检索（词法立即可用、缺向量的 chunk 仅少一路语义），本评测等全部完成后才检索，与 OCE 同口径。
- cc-switch 单题检索 ~2.6–3.1s：951 文件触发 prefilter，且约 1/4 的题进入宽泛模式（broad，需二次召回）。
- 上传耗时主要来自 BCE 同步分块 + 加密 + 写倒排（cc-switch 951 文件约 170–200s），不含向量。
