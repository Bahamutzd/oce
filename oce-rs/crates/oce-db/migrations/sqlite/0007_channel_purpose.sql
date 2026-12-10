-- 嵌入渠道的用途：all = 检索与建索引都用（默认，行为与引入该列前一致），query = 只用于检索，index = 只用于建索引。
ALTER TABLE model_credentials ADD COLUMN purpose TEXT NOT NULL DEFAULT 'all';
