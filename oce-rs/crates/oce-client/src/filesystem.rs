//! 对应 Python `filesystem.py`：工作区扫描与文件准入（大小上限、文本判定）。
//!
//! 准入规则与 Python 相同：文件不超过 `max_file_size`（默认 1 MiB）、不含 NUL 字节、是严格的 UTF-8。
//! `FileAdmissionError` 对应 [`ClientError::FileAdmission`]。

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::error::{ClientError, ClientResult};
use crate::ignore::LayeredIgnoreMatcher;
use crate::util::{mtime_ns, resolve_path};

/// Python `LocalFileSource` 的默认上限：1 MiB。
pub const DEFAULT_MAX_FILE_SIZE: u64 = 1_048_576;

/// 扫描得到的一个文件（只带 stat 信息，内容按需再读，避免整仓内容常驻内存）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedFile {
    /// 相对工作区根的路径（posix 分隔符）。
    pub relative: String,
    pub path: PathBuf,
    pub size: u64,
    pub mtime_ns: i64,
}

/// Python `LocalFileSource`。
#[derive(Debug, Clone)]
pub struct LocalFileSource {
    pub max_file_size: u64,
    /// 测试用：记录每次 `read` 的路径（对应 Python 测试里的 `CountingFileSource`）。
    read_log: Option<Arc<Mutex<Vec<PathBuf>>>>,
}

impl Default for LocalFileSource {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalFileSource {
    pub fn new() -> Self {
        Self::with_max_file_size(DEFAULT_MAX_FILE_SIZE)
    }

    pub fn with_max_file_size(max_file_size: u64) -> Self {
        Self {
            max_file_size,
            read_log: None,
        }
    }

    /// 返回一个会记录读取路径的副本，日志由调用方持有。
    pub fn with_read_log(mut self, log: Arc<Mutex<Vec<PathBuf>>>) -> Self {
        self.read_log = Some(log);
        self
    }

    /// Python `iter_files`：遍历工作区，返回通过忽略规则与大小上限的文件。
    /// 不跟随符号链接目录；符号链接文件按目标 stat（目标不存在则跳过）。
    pub fn iter_files(&self, root: &Path, matcher: &LayeredIgnoreMatcher) -> Vec<ScannedFile> {
        let root = resolve_path(root);
        let mut files = Vec::new();
        let mut stack: Vec<(PathBuf, String)> = vec![(root, String::new())];
        while let Some((directory, base)) = stack.pop() {
            let Ok(entries) = fs::read_dir(&directory) else {
                continue;
            };
            for entry in entries.flatten() {
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };
                let name_os = entry.file_name();
                // 非 UTF-8 文件名无法作为 blob 路径上传，直接跳过。
                let Some(name) = name_os.to_str() else {
                    continue;
                };
                let relative = if base.is_empty() {
                    name.to_string()
                } else {
                    format!("{base}/{name}")
                };
                let path = entry.path();
                let metadata = if file_type.is_symlink() {
                    fs::metadata(&path).ok()
                } else {
                    None
                };
                let is_dir = match &metadata {
                    Some(meta) => meta.is_dir(),
                    None => file_type.is_dir(),
                };
                if is_dir {
                    // 指向目录的符号链接与普通目录一样过规则，但只有真目录才下探。
                    if !matcher.ignores(&relative, true) && !file_type.is_symlink() {
                        stack.push((path, relative));
                    }
                    continue;
                }
                let metadata = match metadata {
                    Some(meta) => meta,
                    None => match entry.metadata() {
                        Ok(meta) => meta,
                        Err(_) => continue,
                    },
                };
                // 只接受普通文件（含指向普通文件的符号链接，与 Python `Path.is_file()` 一致）：
                // FIFO、套接字、设备文件会在 `File::open`/读取处永久阻塞或读出无尽数据。
                if !metadata.is_file()
                    || matcher.ignores(&relative, false)
                    || metadata.len() > self.max_file_size
                {
                    continue;
                }
                files.push(ScannedFile {
                    relative,
                    path,
                    size: metadata.len(),
                    mtime_ns: mtime_ns(&metadata),
                });
            }
        }
        files.sort_by(|a, b| a.relative.cmp(&b.relative));
        files
    }

    /// Python `scan`：路径 → 文本内容（读不出来或不合格的文件跳过）。
    pub fn scan(
        &self,
        root: &Path,
        matcher: &LayeredIgnoreMatcher,
    ) -> std::collections::BTreeMap<String, String> {
        let mut files = std::collections::BTreeMap::new();
        for file in self.iter_files(root, matcher) {
            if let Ok(content) = self.read(&file.path) {
                files.insert(file.relative, content);
            }
        }
        files
    }

    /// Python `read`：读文件并做准入检查，返回 UTF-8 文本。
    pub fn read(&self, path: &Path) -> ClientResult<String> {
        let data = self.read_bytes(path)?;
        String::from_utf8(data).map_err(|_| {
            ClientError::FileAdmission(format!("file is not valid UTF-8: {}", path.display()))
        })
    }

    /// 读文件并做准入检查（大小、NUL、UTF-8），返回已确认是合法 UTF-8 的字节；
    /// 调用方需要哈希时用它可以省掉一次转换。
    pub fn read_bytes(&self, path: &Path) -> ClientResult<Vec<u8>> {
        if let Some(log) = &self.read_log
            && let Ok(mut guard) = log.lock()
        {
            guard.push(path.to_path_buf());
        }
        let file = fs::File::open(path)?;
        let mut data = Vec::new();
        // 多读一个字节用来识别超限，不会把超大文件整个读进内存。
        file.take(self.max_file_size + 1).read_to_end(&mut data)?;
        if data.len() as u64 > self.max_file_size {
            return Err(ClientError::FileAdmission(format!(
                "file exceeds {} bytes: {}",
                self.max_file_size,
                path.display()
            )));
        }
        if data.contains(&0) {
            return Err(ClientError::FileAdmission(format!(
                "binary file is not supported: {}",
                path.display()
            )));
        }
        if std::str::from_utf8(&data).is_err() {
            return Err(ClientError::FileAdmission(format!(
                "file is not valid UTF-8: {}",
                path.display()
            )));
        }
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_rules() {
        let dir = tempfile::tempdir().unwrap();
        let source = LocalFileSource::with_max_file_size(16);
        let ok = dir.path().join("ok.txt");
        fs::write(&ok, "你好").unwrap();
        assert_eq!(source.read(&ok).unwrap(), "你好");

        let big = dir.path().join("big.txt");
        fs::write(&big, "x".repeat(17)).unwrap();
        let err = source.read(&big).unwrap_err();
        assert!(matches!(err, ClientError::FileAdmission(_)));
        assert!(err.to_string().contains("file exceeds 16 bytes"));

        let binary = dir.path().join("bin.dat");
        fs::write(&binary, b"ab\0cd").unwrap();
        assert!(
            source
                .read(&binary)
                .unwrap_err()
                .to_string()
                .starts_with("binary file is not supported")
        );

        let bad = dir.path().join("bad.txt");
        fs::write(&bad, [0xff, 0xfe, 0x41]).unwrap();
        assert!(
            source
                .read(&bad)
                .unwrap_err()
                .to_string()
                .starts_with("file is not valid UTF-8")
        );
    }

    #[test]
    fn iter_files_applies_ignore_and_size_limit() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::create_dir_all(root.join("src")).unwrap();
        fs::create_dir_all(root.join("node_modules/x")).unwrap();
        fs::write(root.join("src/a.py"), "a").unwrap();
        fs::write(root.join("node_modules/x/b.js"), "b").unwrap();
        fs::write(root.join("big.txt"), "x".repeat(40)).unwrap();
        fs::write(root.join(".gitignore"), "skip.txt\n").unwrap();
        fs::write(root.join("skip.txt"), "s").unwrap();
        let matcher = LayeredIgnoreMatcher::new(root, &[]);
        let source = LocalFileSource::with_max_file_size(16);
        let names: Vec<String> = source
            .iter_files(root, &matcher)
            .into_iter()
            .map(|file| file.relative)
            .collect();
        assert_eq!(names, vec![".gitignore", "src/a.py"]);
    }

    /// FIFO 不是普通文件：扫描必须跳过它，否则后续读取会永久阻塞。符号链接指向普通文件仍要收录。
    #[cfg(unix)]
    #[test]
    fn iter_files_skips_fifo_but_keeps_symlink_to_file() {
        use std::process::Command;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::write(root.join("real.txt"), "r").unwrap();
        std::os::unix::fs::symlink(root.join("real.txt"), root.join("link.txt")).unwrap();
        let status = Command::new("mkfifo")
            .arg(root.join("pipe.fifo"))
            .status()
            .unwrap();
        assert!(status.success());
        // 指向 FIFO 的符号链接同样不是普通文件。
        std::os::unix::fs::symlink(root.join("pipe.fifo"), root.join("pipe-link")).unwrap();
        let matcher = LayeredIgnoreMatcher::new(root, &[]);
        let names: Vec<String> = LocalFileSource::new()
            .iter_files(root, &matcher)
            .into_iter()
            .map(|file| file.relative)
            .collect();
        assert_eq!(names, vec!["link.txt", "real.txt"]);
    }
}
