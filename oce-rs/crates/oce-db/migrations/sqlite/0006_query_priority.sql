-- 嵌入渠道的检索优先级：检索路径（算查询向量）按它分主备，建索引路径仍按 priority。
-- 为空 = 与 priority 相同（行为与引入该列前一致）。
ALTER TABLE model_credentials ADD COLUMN query_priority INTEGER;
