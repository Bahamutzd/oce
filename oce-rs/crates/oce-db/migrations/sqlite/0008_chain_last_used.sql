-- 链的最后使用时间：检索按 checkpoint 使用某条链时刷新（同一条链约 10 分钟内只写一次），同步推进链仍只更新 updated_at。
-- GC 按 max(updated_at, last_used_at) 判定链是否过期：只检索、长期不同步的链不再被误判过期，它的 blob 也就不会被删。
-- 可空：没有写这一列的插入（旧版本进程、测试夹具）读取时按 updated_at 回落（COALESCE）。
-- 已有链回填为迁移时间而不是 updated_at：迁移前没有检索使用的记录，按 updated_at 回填会让「只检索、30 天没同步」
-- 的在用链在升级后第一次自动清理时就被删掉（连同它的 blob，客户端只能整仓重新嵌入）；回填为迁移时间等于给每条已有链
-- 一个完整 TTL 的宽限期，真正没人用的链在宽限期满后照常清理。格式与 sqlx 写入的 RFC3339 文本一致（毫秒、+00:00）。
-- chains 表每个工作区只有一行，回填瞬间完成。
ALTER TABLE chains ADD COLUMN last_used_at TEXT;
UPDATE chains SET last_used_at = strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now');
