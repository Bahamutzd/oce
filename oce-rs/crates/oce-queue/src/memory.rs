//! 进程内队列：个人模式（无 Redis）使用，语义与 `RedisQueue` 对齐。

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use async_trait::async_trait;
use oce_core::OceResult;
use oce_core::ports::Queue;
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;

#[derive(Default)]
struct State {
    /// 队头（front）是最后被消费的一端，与 Redis 的 LPUSH / 从尾部取一致：FIFO。
    main: VecDeque<String>,
    processing: VecDeque<String>,
    /// 在飞哨兵：主队列 ∪ 处理中，O(log n) 判重。
    pending: BTreeSet<String>,
}

#[derive(Default)]
pub struct InMemoryQueue {
    state: Mutex<State>,
    notify: Notify,
}

impl InMemoryQueue {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Queue for InMemoryQueue {
    async fn enqueue(&self, blob_name: &str) -> OceResult<()> {
        let mut st = self.state.lock().await;
        if st.pending.insert(blob_name.to_string()) {
            st.main.push_front(blob_name.to_string());
            // notify_one 会保存一个许可：即使消费者尚未进入等待也不会丢唤醒。
            self.notify.notify_one();
        }
        Ok(())
    }

    /// `timeout_secs == 0` 与 Redis BLMOVE 一致，表示一直阻塞。
    async fn dequeue(&self, timeout_secs: u64) -> OceResult<Option<String>> {
        let deadline =
            (timeout_secs > 0).then(|| Instant::now() + Duration::from_secs(timeout_secs));
        loop {
            {
                let mut st = self.state.lock().await;
                if let Some(item) = st.main.pop_back() {
                    st.processing.push_front(item.clone());
                    // 还有剩余时把唤醒传给其他等待者（多 worker 并发消费）。
                    if !st.main.is_empty() {
                        self.notify.notify_one();
                    }
                    return Ok(Some(item));
                }
            }
            match deadline {
                None => self.notify.notified().await,
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Ok(None);
                    }
                    if tokio::time::timeout(deadline - now, self.notify.notified())
                        .await
                        .is_err()
                    {
                        return Ok(None);
                    }
                }
            }
        }
    }

    async fn try_dequeue_many(&self, max: usize) -> OceResult<Vec<String>> {
        let mut st = self.state.lock().await;
        let mut items = Vec::new();
        while items.len() < max {
            let Some(item) = st.main.pop_back() else {
                break;
            };
            st.processing.push_front(item.clone());
            items.push(item);
        }
        if !st.main.is_empty() {
            self.notify.notify_one();
        }
        Ok(items)
    }

    async fn ack(&self, blob_name: &str) -> OceResult<()> {
        let mut st = self.state.lock().await;
        remove_first(&mut st.processing, blob_name);
        st.pending.remove(blob_name);
        Ok(())
    }

    async fn fail(&self, blob_name: &str) -> OceResult<()> {
        self.ack(blob_name).await
    }

    async fn size(&self) -> OceResult<usize> {
        Ok(self.state.lock().await.main.len())
    }

    async fn recover_processing(&self) -> OceResult<usize> {
        let mut st = self.state.lock().await;
        let mut n = 0;
        // RPOPLPUSH：处理中队尾 -> 主队列队头。
        while let Some(item) = st.processing.pop_back() {
            st.main.push_front(item);
            n += 1;
        }
        st.pending = st.main.iter().cloned().collect();
        if n > 0 {
            self.notify.notify_one();
        }
        Ok(n)
    }

    async fn inflight_set(&self) -> OceResult<BTreeSet<String>> {
        Ok(self.state.lock().await.pending.clone())
    }

    async fn purge(&self) -> OceResult<usize> {
        let mut st = self.state.lock().await;
        let n = st.main.len() + st.processing.len();
        *st = State::default();
        Ok(n)
    }

    async fn retain(&self, blob_names: &BTreeSet<String>) -> OceResult<usize> {
        let mut st = self.state.lock().await;
        let before = st.main.len() + st.processing.len();
        st.main.retain(|b| blob_names.contains(b));
        st.processing.retain(|b| blob_names.contains(b));
        let removed = before - st.main.len() - st.processing.len();
        if removed > 0 {
            st.pending = st
                .main
                .iter()
                .chain(st.processing.iter())
                .cloned()
                .collect();
        }
        Ok(removed)
    }
}

fn remove_first(list: &mut VecDeque<String>, item: &str) {
    if let Some(pos) = list.iter().position(|x| x == item) {
        list.remove(pos);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn set(items: &[&str]) -> BTreeSet<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[tokio::test]
    async fn fifo_and_dedup() {
        let q = InMemoryQueue::new();
        q.enqueue("a").await.unwrap();
        q.enqueue("b").await.unwrap();
        q.enqueue("a").await.unwrap(); // 重复入队被忽略
        assert_eq!(q.size().await.unwrap(), 2);
        assert_eq!(q.dequeue(1).await.unwrap().as_deref(), Some("a"));
        // 处理中仍属在飞：再次入队仍被去重
        q.enqueue("a").await.unwrap();
        assert_eq!(q.size().await.unwrap(), 1);
        assert_eq!(q.dequeue(1).await.unwrap().as_deref(), Some("b"));
        assert_eq!(q.inflight_set().await.unwrap(), set(&["a", "b"]));
    }

    #[tokio::test]
    async fn try_dequeue_many_is_nonblocking_fifo_and_moves_to_processing() {
        let q = InMemoryQueue::new();
        assert!(q.try_dequeue_many(3).await.unwrap().is_empty());
        for n in ["a", "b", "c", "d"] {
            q.enqueue(n).await.unwrap();
        }
        assert_eq!(q.try_dequeue_many(3).await.unwrap(), vec!["a", "b", "c"]);
        assert_eq!(q.size().await.unwrap(), 1);
        // 已移入处理中：仍属在飞，崩溃恢复能找回。
        assert_eq!(q.inflight_set().await.unwrap(), set(&["a", "b", "c", "d"]));
        assert_eq!(q.recover_processing().await.unwrap(), 3);
        assert_eq!(q.size().await.unwrap(), 4);
    }

    #[tokio::test]
    async fn ack_and_fail_release_pending() {
        let q = InMemoryQueue::new();
        q.enqueue("a").await.unwrap();
        q.enqueue("b").await.unwrap();
        q.dequeue(1).await.unwrap();
        q.dequeue(1).await.unwrap();
        q.ack("a").await.unwrap();
        q.fail("b").await.unwrap();
        assert!(q.inflight_set().await.unwrap().is_empty());
        // 释放后可重新入队（worker 重试路径）
        q.enqueue("b").await.unwrap();
        assert_eq!(q.size().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn dequeue_times_out() {
        let q = InMemoryQueue::new();
        let start = Instant::now();
        assert_eq!(q.dequeue(1).await.unwrap(), None);
        assert!(start.elapsed() >= Duration::from_millis(900));
    }

    #[tokio::test]
    async fn dequeue_wakes_on_enqueue() {
        let q = Arc::new(InMemoryQueue::new());
        let q2 = q.clone();
        let h = tokio::spawn(async move { q2.dequeue(5).await.unwrap() });
        tokio::time::sleep(Duration::from_millis(50)).await;
        q.enqueue("x").await.unwrap();
        assert_eq!(h.await.unwrap().as_deref(), Some("x"));
    }

    #[tokio::test]
    async fn multiple_consumers_each_get_one() {
        let q = Arc::new(InMemoryQueue::new());
        let mut handles = Vec::new();
        for _ in 0..3 {
            let q = q.clone();
            handles.push(tokio::spawn(async move { q.dequeue(5).await.unwrap() }));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        for n in ["a", "b", "c"] {
            q.enqueue(n).await.unwrap();
        }
        let mut got = BTreeSet::new();
        for h in handles {
            got.insert(h.await.unwrap().unwrap());
        }
        assert_eq!(got, set(&["a", "b", "c"]));
    }

    #[tokio::test]
    async fn recover_processing_requeues() {
        let q = InMemoryQueue::new();
        for n in ["a", "b", "c"] {
            q.enqueue(n).await.unwrap();
        }
        q.dequeue(1).await.unwrap(); // a 处理中（模拟崩溃残留）
        q.dequeue(1).await.unwrap(); // b
        assert_eq!(q.size().await.unwrap(), 1);
        assert_eq!(q.recover_processing().await.unwrap(), 2);
        assert_eq!(q.size().await.unwrap(), 3);
        assert_eq!(q.inflight_set().await.unwrap(), set(&["a", "b", "c"]));
        // 恢复后仍保持去重
        q.enqueue("a").await.unwrap();
        assert_eq!(q.size().await.unwrap(), 3);
        assert_eq!(q.recover_processing().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn purge_clears_everything() {
        let q = InMemoryQueue::new();
        q.enqueue("a").await.unwrap();
        q.enqueue("b").await.unwrap();
        q.dequeue(1).await.unwrap();
        assert_eq!(q.purge().await.unwrap(), 2);
        assert_eq!(q.size().await.unwrap(), 0);
        assert!(q.inflight_set().await.unwrap().is_empty());
        // pending 一并清掉，否则这些 blob 永远无法重新入队
        q.enqueue("a").await.unwrap();
        assert_eq!(q.size().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn retain_keeps_order_and_rebuilds_pending() {
        let q = InMemoryQueue::new();
        for n in ["a", "b", "c", "d"] {
            q.enqueue(n).await.unwrap();
        }
        q.dequeue(1).await.unwrap(); // a 处理中
        assert_eq!(q.retain(&set(&["a", "c", "d"])).await.unwrap(), 1);
        assert_eq!(q.inflight_set().await.unwrap(), set(&["a", "c", "d"]));
        assert_eq!(q.retain(&set(&["a", "c", "d"])).await.unwrap(), 0);
        assert_eq!(q.dequeue(1).await.unwrap().as_deref(), Some("c"));
        assert_eq!(q.dequeue(1).await.unwrap().as_deref(), Some("d"));
        assert_eq!(q.retain(&set(&[])).await.unwrap(), 3);
        assert!(q.inflight_set().await.unwrap().is_empty());
    }
}
