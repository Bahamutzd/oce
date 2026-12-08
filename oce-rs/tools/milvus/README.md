# 真实 Milvus 3.0 验证（服务模式）

在 8 核测试机上用 podman 部署 `milvusdb/milvus:v3.0.0` 单机版（内嵌 etcd + 本地存储），验证 `oce-vector` 的 Milvus REST v2 后端，
并用真实模型（硅基流动 Qwen3-Embedding/Reranker）跑服务模式（PostgreSQL + Redis + Milvus + 后台 worker）端到端评测。

## 部署

```bash
apt-get install -y podman     # 不要装 Docker：它会改 iptables；容器一律 --network host
podman pull docker.m.daocloud.io/milvusdb/milvus:v3.0.0      # Docker Hub 慢时用国内镜像前缀
/data/oce-bench/milvus/start-milvus.sh      # 即本目录 start-milvus.sh；数据 /data/oce-bench/milvus/data，--cpuset-cpus 0-3 --memory 4g
curl -s -X POST localhost:19530/v2/vectordb/collections/list -H 'Content-Type: application/json' -d '{}'   # {"code":0,"data":[]}
/data/oce-bench/milvus/stop-milvus.sh --purge   # 停止并删除数据目录（镜像保留）
```

要点：
- 镜像默认以 `milvus` 用户运行，对 bind mount 无写权限，所以脚本加 `--user 0:0`。
- 内嵌 etcd 需要 `ETCD_USE_EMBED=true`、`ETCD_DATA_DIR`、`ETCD_CONFIG_PATH`（脚本生成 `embedEtcd.yaml`）；`COMMON_STORAGETYPE=local`。
- 脚本默认关闭 growing segment 临时索引（`QUERYNODE_SEGCORE_INTERIMINDEX_ENABLEINDEX=false`），原因见下「兼容问题 4」。
- 就绪探测：`http://127.0.0.1:9091/healthz`；REST 在 `19530`。

## 实测发现并修复的兼容问题（`crates/oce-vector/src/milvus.rs`）

1. **JSON 字段返回的是字符串**：`outputFields` 里的 `metadata`（JSON 类型）在 REST 响应中是 `"{\"path\":...}"` 字符串而不是对象，
   原实现读不到 `path/start_line/end_line`（path 退化为 blob_name、行号恒为 1）。现统一经 `json_field` 解析。
2. **写后读/删后读不一致**：集合默认一致性级别是 `Bounded`；创建集合时改为 `params.consistencyLevel=Strong`。
3. **stats 行数为 0**：`get_stats.rowCount` 只含已 flush 的 segment；改用 `query count(*)`（Strong 下立即反映），失败再退回 `get_stats`。
4. **临时索引导致召回下降**：growing segment（刚写入、未封存的段）上 Milvus 会建 IVF_FLAT_CC 临时索引（nlist=128、nprobe=16），
   `ef` 对其无效，实测 recall@30 恒为 0.914（ef=64/512/2048 相同）。cc-switch（951 文件/8252 chunk）因此比嵌入式（精确扫描）低 1.5–3 分。
   关闭该临时索引后 recall@30=1.0000，评测得分与嵌入式持平。这是服务端部署配置，已写入 `start-milvus.sh` 与 `docker-compose.yml` 的 Milvus 段。
   （数据量很大时可改回开启；segment 封存并建好 HNSW 后 `ef` 才生效。）
5. chunk_id 必须 ≤64 字节（VarChar 上限）——测试数据曾因此报 `code=1100`，说明真实 chunk_id 需保持 64 位 hex。

## 大 scope 过滤（blob_name 白名单）：实测数据与方案

集合 3 万行 × 1024 维（1 万个 blob），HNSW M=32/efC=512，limit=30，三次取值（ms，测试机有其它负载，噪声较大）：

| scope 大小 | 字面量 `blob_name in [..]`（请求体） | 模板参数 `blob_name in {blob_names}` + `exprParams` |
|---|---|---|
| 1 / 10 / 100 | 9–90 | 8–90 |
| 951 | 24–204（63KB） | 22–93 |
| 5000 | 189–301（332KB） | 107–116 |
| 20000 | 602–1071（1.3MB） | 522–706 |
| 50000 | 1752–3307（3.3MB） | 1288–1506 |
| 100000 | 3287–5791（6.6MB） | 2991–3592 |
| 200000 | 7708–11194（13MB） | 5186–6981 |

- Milvus 3.0 **没有表达式长度上限问题**：字面量 2 万名（1.3MB）乃至 20 万名（13MB）都能解析，只是线性变慢。
- REST v2 的模板参数字段名是 **`exprParams`**（不是 `filterParams`，用后者会报 `expression template variable ... not found`）。
- 按 1000 个一批拆成 20 批并合并 top-k：共约 1.2s，比单次模板参数查询（约 0.7s）慢，且要自己合并 top-k，放弃。
- 「不过滤取更大 limit 再应用侧过滤」：limit=16384 无过滤就要 600–1000ms，且 scope 占比小时会漏召回，放弃。
- **结论**：所有非空 scope 统一用单次 `exprParams` 查询（名字先校验 64 位 hex 并去重）；请求体小，既不受消息体限制，也消除了拼接表达式的注入面。
  删除同样走 `exprParams`，批大小由 100 提到 1000。

## 集成测试

```bash
OCE_TEST_MILVUS_URL=http://127.0.0.1:19530 cargo test -p oce-vector --test milvus_integration -- --test-threads=1
```
未设置 `OCE_TEST_MILVUS_URL` 时测试直接跳过。每个测试使用随机集合名并在结束时删除。覆盖：建集合/索引/加载、upsert 覆盖、search 与
`search_batch`、空/小/951/2 万 scope、阈值、删除、stats、路径集合。

## 服务模式端到端

前置（测试机一次性）：PG 角色与库、Redis、Rust release 二进制：

```bash
sudo -u postgres psql -c "CREATE ROLE oce_milvus LOGIN CREATEDB PASSWORD 'oce_milvus'" -c "CREATE DATABASE oce_milvus_e2e OWNER oce_milvus"
cd /data/oce-bench/agents/milvus/oce-rs && cargo build --release -p oce-server
```

```bash
bash tools/milvus/contract-svc.sh                       # 契约测试（fake-model 替身，服务模式）
bash tools/milvus/run-e2e.sh <tag> <flask|cc-switch> embed    # 清库 + 全量建索引（等后台 worker 写完向量）+ 100 题，rerank 关
bash tools/milvus/run-e2e.sh <tag> <flask|cc-switch> rerank   # 复用索引，rerank 开（同一时刻 PG 库只放一个仓库的索引）
# 嵌入式对照（同一二进制）：bash realmodel/run-quality.sh <tag> <repo> both <oce 二进制>
```
`E2E_PG_URL` / `MILVUS_URL` 可覆盖为 SQLite / 嵌入式向量文件，用来做因素隔离（见下表 m2/m3）。
索引完成判定沿用 `oce bench run` 的 `/agents/blob-status` 轮询，服务模式下由后台 worker 写完 PG 与 Milvus 后才算 indexed。

## 结果（硅基流动 Qwen3-Embedding-0.6B / Qwen3-Reranker-0.6B，各 100 题，Rust 同一二进制）

| 基准 | 模式 | rerank | score_pct | top1 | nDCG | 建索引+评测耗时(s) | p50(ms) | p95(ms) | 错误 |
|---|---|---|---|---|---|---|---|---|---|
| flask | 嵌入式 | 关 | 79.01 | 75 | 83.01 | 19.6 | 194 | 284 | 0 |
| flask | 服务(PG+Milvus) | 关 | 79.03 | 75 | 83.06 | 15.4 | 147 | 207 | 0 |
| flask | 嵌入式 | 开 | 86.36 | 83 | 89.71 | - | 686 | 892 | 0 |
| flask | 服务(PG+Milvus) | 开 | 86.27 | 83 | 89.54 | 67.7 | 659 | 812 | 0 |
| cc-switch | 嵌入式 | 关 | 70.04 | 65 | 75.07 | 23.7 | 200 | 390 | 0 |
| cc-switch | 服务(PG+Milvus) | 关 | 70.31 / 69.66 | 65 / 64 | 75.63 / 75.31 | 19.9 / 21.2 | 189 / 194 | 293 / 299 | 0 |
| cc-switch | 嵌入式 | 开 | 76.95 | 73 | 80.89 | 76.3 | 711 | 958 | 0 |
| cc-switch | 服务(PG+Milvus) | 开 | 76.89 | 73 | 80.79 | 83.4 | 783 | 1104 | 0 |

因素隔离（cc-switch、rerank 关）：关闭临时索引**之前**服务模式得 67.07（PG+Milvus）、68.92（SQLite+Milvus），PG+嵌入式向量为 70.30；
关闭后 70.31，确认差距来自 Milvus 临时索引的近似召回，而非 PG。契约测试：117 个用例中仅 `test_queue_status_personal_mode`
（个人模式队列关闭，服务模式队列启用）一条不同，符合预期。
（偶发的一次 cc-switch 重排 500 是硅基流动连接超时，embedding 退避重试后仍失败，与 Milvus 无关，重跑正常。）
