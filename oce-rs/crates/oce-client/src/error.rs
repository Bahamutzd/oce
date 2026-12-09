//! 客户端错误。Python 版用多个异常类，这里合成一个枚举；`Display` 与 Python `str(exc)` 保持一致，
//! CLI / MCP 直接把它作为错误文本输出。
//! 骨架：client-core 可以新增变体或调整文本，但不要删除或改名已有变体（client-mcp 依赖它们）。

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// Python `ClientConfigurationError`。
    #[error("{0}")]
    Configuration(String),
    /// Python `OceApiError(status_code, detail)`。
    #[error("{detail}")]
    Api { status_code: u16, detail: String },
    /// Python `FileAdmissionError`。
    #[error("{0}")]
    FileAdmission(String),
    /// Python `BlobCompatibilityError`。
    #[error("{0}")]
    BlobCompatibility(String),
    /// Python `CheckpointResetRequired`。
    #[error("{0}")]
    CheckpointResetRequired(String),
    /// 等待 blob 就绪超时（Python `TimeoutError`）。
    #[error("{0}")]
    Timeout(String),
    /// 网络/传输层错误（连接失败、读超时等）。
    #[error("{0}")]
    Transport(String),
    /// 本地状态库错误。
    #[error("{0}")]
    State(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub type ClientResult<T> = Result<T, ClientError>;
