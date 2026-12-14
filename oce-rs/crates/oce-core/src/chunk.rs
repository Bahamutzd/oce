//! Chunk 值对象（对应 Python `domain/chunk/types.py`）。

use sha2::{Digest, Sha256};

use crate::blob::is_valid_sha256;
use crate::errors::{OceError, OceResult};

/// 内容引用：content_hash + 1 起始闭区间行号。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChunkRef {
    pub content_hash: String,
    pub start_line: u32,
    pub end_line: u32,
    /// 该出现位置的结构上下文（作用域链 / 标题路径），随位置而非内容保存。
    pub scope: Option<String>,
}

impl ChunkRef {
    pub fn new(content_hash: impl Into<String>, start_line: u32, end_line: u32) -> OceResult<Self> {
        let content_hash = content_hash.into();
        validate(&content_hash, start_line, end_line)?;
        Ok(Self {
            content_hash,
            start_line,
            end_line,
            scope: None,
        })
    }
}

/// 内容寻址的代码块；`content` 是该行区间的原文，行号与 formatter 打印的一致。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    pub content_hash: String,
    pub path: String,
    pub content: String,
    pub start_line: u32,
    pub end_line: u32,
    pub chunk_type: Option<String>,
    /// 结构上下文（cAST 作用域链，文档为标题路径）。内容寻址的 chunk 可出现在不同上下文，
    /// 所以它不进 `chunks` 表，只随 `blob_chunks` 的出现位置持久化（见 `ChunkRef::scope`）。
    pub scope: Option<String>,
}

impl Chunk {
    pub fn new(
        path: impl Into<String>,
        content: impl Into<String>,
        start_line: u32,
        end_line: u32,
        chunk_type: Option<String>,
    ) -> OceResult<Self> {
        let content = content.into();
        let content_hash = Self::compute_hash(&content);
        validate(&content_hash, start_line, end_line)?;
        Ok(Self {
            content_hash,
            path: path.into(),
            content,
            start_line,
            end_line,
            chunk_type,
            scope: None,
        })
    }

    /// 附带结构上下文；空串视为没有。
    pub fn with_scope(mut self, scope: Option<String>) -> Self {
        self.scope = scope.filter(|s| !s.trim().is_empty());
        self
    }

    pub fn compute_hash(content: &str) -> String {
        sha256_hex(content.as_bytes())
    }

    pub fn to_ref(&self) -> ChunkRef {
        ChunkRef {
            content_hash: self.content_hash.clone(),
            start_line: self.start_line,
            end_line: self.end_line,
            scope: self.scope.clone(),
        }
    }

    pub fn line_count(&self) -> u32 {
        self.end_line - self.start_line + 1
    }
}

/// 已持久化的 chunk 出现位置，可直接写入向量索引。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocatedChunk {
    pub blob_name: String,
    pub content_hash: String,
    pub path: String,
    pub content: String,
    pub start_line: u32,
    pub end_line: u32,
    pub scope: Option<String>,
}

impl LocatedChunk {
    /// 向量库主键：sha256("{blob_name}\n{content_hash}\n{start}:{end}")。
    pub fn chunk_id(&self) -> String {
        let raw = format!(
            "{}\n{}\n{}:{}",
            self.blob_name, self.content_hash, self.start_line, self.end_line
        );
        sha256_hex(raw.as_bytes())
    }

    /// 送去嵌入的文本：带文件路径头与（若有）作用域行，使路径与结构信息参与语义。
    pub fn embedding_text(&self) -> String {
        match self.scope.as_deref().filter(|s| !s.is_empty()) {
            Some(scope) => format!("File: {}\nScope: {}\n\n{}", self.path, scope, self.content),
            None => format!("File: {}\n\n{}", self.path, self.content),
        }
    }

    /// 本出现位置的嵌入输入指纹：与 `embed_key(fingerprint, &self.embedding_text())` 逐位相同，
    /// 但按同样的字节顺序直接喂给哈希，不拼接嵌入文本。
    pub fn embed_key(&self, fingerprint: &str) -> EmbedKey {
        self.embed_key_at(fingerprint, &self.path)
    }

    /// 假设本出现位置的文件路径是 `path` 时的嵌入输入指纹（只换 `File:` 行，作用域与正文不变）。
    /// 跨前缀复用用它算「同一文件在下层项目里的相对路径」对应的指纹。
    pub fn embed_key_at(&self, fingerprint: &str, path: &str) -> EmbedKey {
        let mut h = embed_key_hasher(fingerprint);
        h.update(b"File: ");
        h.update(path.as_bytes());
        if let Some(scope) = self.scope.as_deref().filter(|s| !s.is_empty()) {
            h.update(b"\nScope: ");
            h.update(scope.as_bytes());
        }
        h.update(b"\n\n");
        h.update(self.content.as_bytes());
        h.finalize().into()
    }
}

/// 嵌入输入指纹：`sha256(文档嵌入指纹 + "\0" + 完整嵌入文本)`。
///
/// 「文档嵌入指纹」由嵌入器给出（`Embedder::document_fingerprint`：模型、维度、文档侧 input_type、
/// 切段窗口与重叠），完整嵌入文本含 `File:` / `Scope:` 头，所以相同正文出现在不同路径或作用域下指纹不同——
/// 只有「同一配置、逐字相同的模型输入」才会撞上，可以直接复用已有向量而不改变结果。
/// 指纹由嵌入器按固定格式生成、不含 NUL，`\0` 分隔没有歧义。
pub type EmbedKey = [u8; 32];

/// 任意嵌入文本（如路径文档）的指纹，定义见 [`EmbedKey`]。
pub fn embed_key(fingerprint: &str, text: &str) -> EmbedKey {
    let mut h = embed_key_hasher(fingerprint);
    h.update(text.as_bytes());
    h.finalize().into()
}

fn embed_key_hasher(fingerprint: &str) -> Sha256 {
    let mut h = Sha256::new();
    h.update(fingerprint.as_bytes());
    h.update([0u8]);
    h
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn validate(content_hash: &str, start_line: u32, end_line: u32) -> OceResult<()> {
    if !is_valid_sha256(content_hash) {
        return Err(OceError::domain(format!(
            "Invalid content_hash: {content_hash}"
        )));
    }
    if start_line < 1 || end_line < start_line {
        return Err(OceError::domain(format!(
            "Invalid line range: {start_line} - {end_line}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_sha256_of_utf8() {
        assert_eq!(
            Chunk::compute_hash("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn rejects_bad_line_range() {
        assert!(Chunk::new("a.py", "x", 0, 1, None).is_err());
        assert!(Chunk::new("a.py", "x", 3, 2, None).is_err());
        assert_eq!(Chunk::new("a.py", "x", 2, 4, None).unwrap().line_count(), 3);
    }

    #[test]
    fn located_chunk_id_and_embedding_text() {
        let located = LocatedChunk {
            blob_name: "b".into(),
            content_hash: "h".into(),
            path: "src/a.py".into(),
            content: "print(1)".into(),
            start_line: 1,
            end_line: 2,
            scope: None,
        };
        assert_eq!(located.chunk_id(), sha256_hex(b"b\nh\n1:2"));
        assert_eq!(located.embedding_text(), "File: src/a.py\n\nprint(1)");
        let scoped = LocatedChunk {
            scope: Some("class A > def f".into()),
            ..located
        };
        assert_eq!(
            scoped.embedding_text(),
            "File: src/a.py\nScope: class A > def f\n\nprint(1)"
        );
    }

    /// 出现位置的指纹与「拼出嵌入文本再求指纹」逐位相同（含有无作用域、空作用域）；
    /// 指纹、路径、作用域、正文任一不同，指纹都不同；行号与 blob 不参与。
    #[test]
    fn located_embed_key_matches_embedding_text() {
        let base = LocatedChunk {
            blob_name: "b".into(),
            content_hash: "h".into(),
            path: "src/a.py".into(),
            content: "print(1)\n".into(),
            start_line: 1,
            end_line: 2,
            scope: None,
        };
        let variants = [
            base.clone(),
            LocatedChunk {
                scope: Some("class A > def f".into()),
                ..base.clone()
            },
            LocatedChunk {
                scope: Some(String::new()),
                ..base.clone()
            },
        ];
        for c in &variants {
            assert_eq!(c.embed_key("fp"), embed_key("fp", &c.embedding_text()));
        }
        assert_eq!(variants[0].embed_key("fp"), variants[2].embed_key("fp"));
        assert_ne!(variants[0].embed_key("fp"), variants[1].embed_key("fp"));
        assert_ne!(base.embed_key("fp"), base.embed_key("fp2"));
        let moved = LocatedChunk {
            blob_name: "other".into(),
            start_line: 10,
            end_line: 11,
            ..base.clone()
        };
        assert_eq!(base.embed_key("fp"), moved.embed_key("fp"));
        let renamed = LocatedChunk {
            path: "src/b.py".into(),
            ..base.clone()
        };
        assert_ne!(base.embed_key("fp"), renamed.embed_key("fp"));
        assert_eq!(base.embed_key_at("fp", "src/b.py"), renamed.embed_key("fp"));
        assert_eq!(renamed.embed_key_at("fp", "src/a.py"), base.embed_key("fp"));
        let edited = LocatedChunk {
            content: "print(2)\n".into(),
            ..base.clone()
        };
        assert_ne!(base.embed_key("fp"), edited.embed_key("fp"));
    }
}
