-- symbol_occurrences 的唯一约束 (identifier, blob_name, content_hash, kind) 以 identifier 为前缀，
-- 已能服务按 identifier 的查询；单列索引只增加写放大（大库索引期约 1/3 的写开销）。
DROP INDEX IF EXISTS ix_symbol_occurrences_identifier;
