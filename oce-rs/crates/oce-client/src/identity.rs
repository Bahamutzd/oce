//! 对应 Python `identity.py`：与服务端一致的内容地址（`sha256(路径 UTF-8 + 内容 UTF-8)` 的小写 hex）。

use sha2::{Digest, Sha256};

use crate::error::{ClientError, ClientResult};

/// Python `Sha256BlobIdentity`。
#[derive(Debug, Clone, Copy, Default)]
pub struct Sha256BlobIdentity;

impl Sha256BlobIdentity {
    /// Python `calculate(path, content)`；路径为空时报与 Python `ValueError` 相同的错误。
    pub fn calculate(&self, path: &str, content: &str) -> ClientResult<String> {
        self.calculate_bytes(path, content.as_bytes())
    }

    /// 内容已经是（校验过的）UTF-8 字节时直接哈希，省掉一次 `String` 转换；结果与 `calculate` 相同。
    pub fn calculate_bytes(&self, path: &str, content: &[u8]) -> ClientResult<String> {
        if path.is_empty() {
            return Err(ClientError::Value("path must be a non-empty string".into()));
        }
        let mut digest = Sha256::new();
        digest.update(path.as_bytes());
        digest.update(content);
        Ok(hex::encode(digest.finalize()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_matches_oce_contract() {
        // 来自 Python `tests/test_core.py::test_hash_matches_oce_contract`。
        assert_eq!(
            Sha256BlobIdentity
                .calculate("src/main.py", "print(1)")
                .unwrap(),
            "69077264fad0c3c3321a9a1c36b0595f6c8c362e1d9529ac6f17431c753edfff"
        );
    }

    #[test]
    fn empty_path_is_rejected() {
        assert!(Sha256BlobIdentity.calculate("", "x").is_err());
    }
}
