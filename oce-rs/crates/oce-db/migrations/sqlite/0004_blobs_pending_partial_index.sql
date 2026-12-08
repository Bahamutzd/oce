-- `pending_among` 的谓词是负条件 `status NOT IN ('ready','error')`，ix_blobs_status 无法用于它，
-- 每个 added 检索请求都会全表扫描 blobs。建与谓词完全一致的部分索引：只含未完成（pending 及未知状态）的行，
-- ready 占绝大多数时索引近乎为空。查询条件必须与此处逐字等价，规划器才会选用它。
CREATE INDEX ix_blobs_not_done ON blobs (blob_name) WHERE status NOT IN ('ready', 'error');
