//! 回退到旧二进制（v0.3.1 / `3e2e8da`，元数据库迁移版本 7）之前的检查与降级：`oce downgrade`。
//!
//! 经过验证的流程（README「回退到旧版本」，端到端测试 `tests/downgrade.rs`）：
//! 1. 以 `OCE_VECTOR_DEDUP_CONTENT=0` 启动本版本，等 `/admin/reports/storage` 的 `vector.content.state` 回到 `local`
//!    （后台把正文补回向量库）；
//! 2. 停服、备份数据目录；
//! 3. `oce downgrade`（预演）确认要做的事，`oce downgrade --apply` 执行；
//! 4. 换回旧二进制启动。
//!
//! 本模块做第 3 步：先检查个人模式嵌入式向量库的正文已在向量库里（记录的状态为 `local` 或没有记录），否则旧版本会读到空正文；
//! 再连接元数据库（**不跑迁移**，跑了就又把 0008 加回来；SQLite 文件不存在时拒绝，不创建空库），调
//! [`oce_db::downgrade_to_v7`]。

use std::path::PathBuf;

use oce_config::Settings;
use oce_core::{OceError, OceResult};
use oce_db::{DbTarget, DowngradeReport, parse_db_url};

/// [`downgrade`] 的结果。
#[derive(Debug, Clone)]
pub struct DowngradeOutcome {
    /// 元数据库的降级报告（要执行 / 已执行的语句）。
    pub db: DowngradeReport,
    /// 个人模式嵌入式向量库文件（Milvus 时为 `None`）。
    pub vector_file: Option<PathBuf>,
    /// 向量库记录的正文存放状态（`None` = 没有记录，等同 `local`）。
    pub vector_content_state: Option<String>,
    /// 不能降级的原因（预演时照样返回报告，`apply` 时直接报错、不改库）。
    pub blocker: Option<String>,
}

/// 向量库正文不在向量库里时的处理步骤。
fn content_blocker(file: &std::path::Path, state: &str) -> String {
    format!(
        "向量库 {} 的 chunk 正文存放状态是 {state}（正文在元数据库里，旧版本会读到空正文）。\
         请先以 OCE_VECTOR_DEDUP_CONTENT=0 启动本版本，等 /admin/reports/storage 的 vector.content.state \
         变成 local（且 vector.content.last_error 为空），停服后再执行降级",
        file.display()
    )
}

/// 检查并降级（见模块说明）。`apply = false` 只预演：返回将执行的语句与阻止降级的原因，不改任何文件。
/// 调用方负责确保服务已停止。
pub async fn downgrade(settings: &Settings, apply: bool) -> OceResult<DowngradeOutcome> {
    let (vector_file, vector_content_state) = if settings.milvus.is_remote() {
        (None, None)
    } else {
        let file = PathBuf::from(&settings.milvus.endpoint);
        let state = oce_vector::read_content_state(&file)?;
        (Some(file), state)
    };
    let blocker = match (&vector_file, vector_content_state.as_deref()) {
        (Some(file), Some(state)) if state != "local" => Some(content_blocker(file, state)),
        _ => None,
    };
    if apply && let Some(blocker) = &blocker {
        return Err(OceError::Conflict(blocker.clone()));
    }
    match parse_db_url(&settings.database.url)? {
        DbTarget::Sqlite(None) => {
            return Err(OceError::Conflict(
                "DB_URL 是内存库，没有可降级的元数据库".to_owned(),
            ));
        }
        DbTarget::Sqlite(Some(path)) if !path.is_file() => {
            return Err(OceError::Conflict(format!(
                "元数据库文件不存在: {}（检查 --data-dir / DB_URL）",
                path.display()
            )));
        }
        _ => {}
    }
    let pool = oce_db::connect(&settings.database.url, 1, 0).await?;
    let report = oce_db::downgrade_to_v7(&pool, apply).await;
    pool.close().await;
    Ok(DowngradeOutcome {
        db: report?,
        vector_file,
        vector_content_state,
        blocker,
    })
}
