//! Chain 聚合根：客户端工作集（对应 Python `domain/chain/chain.py`）。

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct Chain {
    /// uuid4 的 32 位小写 hex（无连字符）。
    pub chain_id: String,
    pub version: i32,
    pub members: BTreeSet<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl Chain {
    pub fn create(members: impl IntoIterator<Item = String>) -> Self {
        let now = Utc::now();
        Self {
            chain_id: Uuid::new_v4().simple().to_string(),
            version: 1,
            members: members.into_iter().collect(),
            created_at: now,
            updated_at: now,
        }
    }

    /// 增量更新：`members ∪ added − deleted`，版本 +1。
    pub fn apply_checkpoint(&mut self, added: &[String], deleted: &[String]) {
        self.members.extend(added.iter().cloned());
        for name in deleted {
            self.members.remove(name);
        }
        self.version += 1;
        self.updated_at = Utc::now();
    }

    pub fn contains(&self, blob_name: &str) -> bool {
        self.members.contains(blob_name)
    }

    /// 不透明令牌 `{chain_id}:{version}`，客户端只需存储并回传。
    pub fn checkpoint_token(&self) -> String {
        format!("{}:{}", self.chain_id, self.version)
    }

    /// 解析令牌为 `(chain_id, version)`；格式非法返回 `None`。
    pub fn parse_checkpoint_token(token: &str) -> Option<(String, i32)> {
        let (chain_id, version) = token.rsplit_once(':')?;
        if chain_id.is_empty() || version.is_empty() || !version.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        Uuid::parse_str(chain_id).ok()?;
        Some((chain_id.to_owned(), version.parse().ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_round_trip() {
        let chain = Chain::create(["a".to_owned()]);
        let token = chain.checkpoint_token();
        assert_eq!(
            Chain::parse_checkpoint_token(&token),
            Some((chain.chain_id.clone(), 1))
        );
    }

    #[test]
    fn token_accepts_hyphenated_uuid_and_rejects_garbage() {
        let id = Uuid::new_v4().to_string();
        assert_eq!(
            Chain::parse_checkpoint_token(&format!("{id}:7")),
            Some((id, 7))
        );
        for bad in [
            "",
            "x",
            ":1",
            "abc:1",
            "abc:",
            &format!("{}:x", Uuid::new_v4()),
        ] {
            assert_eq!(Chain::parse_checkpoint_token(bad), None, "{bad}");
        }
    }

    #[test]
    fn checkpoint_applies_added_then_deleted_and_bumps_version() {
        let mut chain = Chain::create(["a".to_owned(), "b".to_owned()]);
        chain.apply_checkpoint(&["c".to_owned()], &["a".to_owned()]);
        assert_eq!(
            chain.members.iter().cloned().collect::<Vec<_>>(),
            ["b", "c"]
        );
        assert_eq!(chain.version, 2);
    }
}
