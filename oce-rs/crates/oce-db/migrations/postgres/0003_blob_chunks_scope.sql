-- chunk 的结构上下文（作用域链 / 标题路径）：内容寻址的 chunk 可出现在不同上下文，
-- 所以跟随「出现位置」存在 blob_chunks，而不是 chunks。旧行为 NULL，嵌入文本退化为只带文件路径。
ALTER TABLE blob_chunks ADD COLUMN scope TEXT;
