//! 按语言分发的切块路由（对应 Python `domain/chunk/router.py` 与 `application/factories/chunker.py`）。

use std::sync::Arc;

use oce_config::ChunkingSettings;
use oce_core::Chunk;
use oce_core::ports::Chunker;

use crate::cast::CastChunker;
use crate::jsp::JspChunker;
use crate::lang::detect_language;
use crate::markdown::MarkdownChunker;
use crate::recursive::RecursiveChunker;
use crate::vue::VueChunker;

pub struct LanguageChunkerRouter {
    cast: CastChunker,
    markdown: MarkdownChunker,
    jsp: JspChunker,
    vue: VueChunker,
    fallback: Arc<RecursiveChunker>,
    scope_enabled: bool,
}

impl LanguageChunkerRouter {
    /// 参数不合法（如 `recursive_overlap >= recursive_size`）时自动钳制到合法范围，
    /// 配置错误不应让进程在装配阶段崩溃。
    pub fn new(settings: &ChunkingSettings) -> Self {
        let size = settings.recursive_size.max(1);
        let overlap = settings.recursive_overlap.min(size - 1);
        let fallback = Arc::new(RecursiveChunker::new(size, overlap).unwrap_or_default());
        // ast_max_size 已钳到 >= 1，构造不会失败；万一失败退化为默认窗口大小的同款构造。
        let cast = CastChunker::new(settings.ast_max_size.max(1), fallback.clone())
            .unwrap_or_else(|_| CastChunker::default_with(fallback.clone()))
            .with_java_method_split(settings.java_method_split);
        let mut vue = VueChunker::new(fallback.clone());
        if settings.vue_script_split {
            let splitter = CastChunker::new(settings.ast_max_size.max(1), fallback.clone())
                .unwrap_or_else(|_| CastChunker::default_with(fallback.clone()));
            vue = vue.with_script_split(splitter);
        }
        Self {
            cast,
            markdown: MarkdownChunker::new(fallback.clone()),
            jsp: JspChunker::new(fallback.clone()),
            vue,
            fallback,
            scope_enabled: settings.scope_enabled,
        }
    }
}

impl Chunker for LanguageChunkerRouter {
    fn chunk(&self, content: &str, path: &str) -> Vec<Chunk> {
        // 空或纯空白文件无可索引语义，短路返回空块，让索引管线走“无有效内容 → 直接 ready”。
        if content.trim().is_empty() {
            return Vec::new();
        }
        // scope 关闭时在具体 chunker 内就不计算；vue/jsp/递归回落不产生 scope。
        match detect_language(path) {
            Some("markdown") => self
                .markdown
                .chunk_scoped(content, path, self.scope_enabled),
            Some("jsp") => self.jsp.chunk(content, path),
            Some("vue") | Some("svelte") => self.vue.chunk(content, path),
            Some(lang) if CastChunker::supports(lang) => {
                self.cast.chunk_scoped(content, path, self.scope_enabled)
            }
            _ => self.fallback.chunk(content, path),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_default_off_and_opt_in() {
        // 每节超过 markdown 的最小块长，否则会被合并成一块。
        let section = "text line for the section body\n".repeat(30);
        let doc = format!("# A\n\n{section}\n## B\n\n{section}");
        let off = LanguageChunkerRouter::new(&ChunkingSettings::default());
        assert!(off.chunk(&doc, "a.md").iter().all(|c| c.scope.is_none()));
        let on = LanguageChunkerRouter::new(&ChunkingSettings {
            scope_enabled: true,
            ..ChunkingSettings::default()
        });
        let scopes: Vec<_> = on
            .chunk(&doc, "a.md")
            .into_iter()
            .map(|c| c.scope)
            .collect();
        assert_eq!(scopes, [None, Some("A".to_owned())]);
    }

    #[test]
    fn 关闭scope与开启后清空逐字段一致() {
        let section = "text line for the section body\n".repeat(30);
        let md = format!("# A\n\n{section}\n### C\n\n{section}\n## B\n\n{section}");
        let py =
            "class A:\n    def m(self):\n        return 1\n\n    def n(self):\n        return 2\n"
                .repeat(20);
        let rs = "impl S {\n    fn a(&self) -> i32 {\n        1\n    }\n}\n".repeat(80);
        let files = [
            ("a.md", md.as_str()),
            ("b.py", py.as_str()),
            ("c.rs", rs.as_str()),
            ("d.txt", "plain text\nmore\n"),
            (
                "e.vue",
                "<template>\n<div/>\n</template>\n<script>\nexport default {}\n</script>\n",
            ),
        ];
        let off = LanguageChunkerRouter::new(&ChunkingSettings::default());
        let on = LanguageChunkerRouter::new(&ChunkingSettings {
            scope_enabled: true,
            ..ChunkingSettings::default()
        });
        for (path, src) in files {
            let a = on.chunk(src, path);
            let b = off.chunk(src, path);
            assert_eq!(a.len(), b.len(), "{path}");
            for (x, y) in a.iter().zip(&b) {
                assert!(y.scope.is_none(), "{path}");
                let mut x2 = x.clone();
                x2.scope = None;
                assert_eq!(&x2, y, "{path}");
            }
        }
    }
}
