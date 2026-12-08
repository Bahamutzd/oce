//! 任务队列：Redis 与进程内两种实现（对应 Python `infrastructure/queue/redis_queue.py`）。
//!
//! 两者语义一致：主队列 + 处理中队列 + 在飞去重集合（pending）。
//! 同一 blob_name 在（主队列 ∪ 处理中）内至多一份，防止重复上传造成幽灵消息堆积。

mod memory;
mod redis_queue;

pub use memory::InMemoryQueue;
pub use redis_queue::RedisQueue;
