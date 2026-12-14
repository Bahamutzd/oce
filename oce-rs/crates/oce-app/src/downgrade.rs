//! 回退到旧二进制（v0.3.1 / `3e2e8da`，元数据库迁移版本 7）之前的检查与降级：`oce downgrade`。
//!
//! 经过验证的流程（README「回退到旧版本」，端到端测试 `tests/downgrade.rs`）：
//! 1. 以 `OCE_VECTOR_DEDUP_CONTENT=0` 启动本版本，等 `/admin/reports/storage` 的 `vector.content.state` 回到 `local`
//!    （后台把正文补回向量库）；
//! 2. 停服、备份数据目录；
//! 3. `oce downgrade`（预演）确认要做的事，`oce downgrade --apply` 执行；
//! 4. 换回旧二进制启动。
//!
//! 本模块做第 3 步：先只读地连接元数据库（**不跑迁移**，跑了就又把 0008 加回来；SQLite 文件不存在时拒绝，不创建空库；
//! 不改日志模式），校验它确实是 OCE 的库（迁移版本集合与 checksum 必须与本二进制一致）；再实际检查个人模式嵌入式向量库：
//! 记录的状态必须是 `local` 或没有记录，且没有任何空正文行；元数据库里有 chunk 记录而找不到向量库文件也拒绝。检查通过后 `--apply` 才用读写连接调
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

/// 检查并降级（见模块说明）。`apply = false` 只预演：返回将执行的语句与阻止降级的原因，不改任何文件
/// （预演用只读连接、不创建文件、不切日志模式，向量库只读打开）；`apply = true` 先做同样的检查，通过才用读写连接执行。
/// 调用方负责确保服务已停止。
pub async fn downgrade(settings: &Settings, apply: bool) -> OceResult<DowngradeOutcome> {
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
    // 第一遍：只读预演——校验目标是 OCE 的元数据库（迁移版本集合与 checksum）并探测要做的事。
    let pool = oce_db::connect_for_downgrade(&settings.database.url, false).await?;
    let report = oce_db::downgrade_to_v7(&pool, false).await;
    pool.close().await;
    let mut report = report?;

    let (vector_file, vector_content_state, blocker) = if settings.milvus.is_remote() {
        (None, None, None)
    } else {
        let file = PathBuf::from(&settings.milvus.endpoint);
        let check = oce_vector::inspect_for_downgrade(&file)?;
        let state = check.as_ref().and_then(|c| c.content_state.clone());
        let mut reasons = Vec::new();
        match &check {
            None if report.has_chunks => reasons.push(format!(
                "元数据库里有 chunk 记录（有有效索引），却找不到向量库文件 {}（检查 MILVUS_ENDPOINT / --data-dir），\
                 旧版本会丢掉整个向量索引",
                file.display()
            )),
            None => {}
            Some(check) => {
                if let Some(state) = check.content_state.as_deref().filter(|s| *s != "local") {
                    reasons.push(content_blocker(&file, state));
                }
                if check.empty_content_rows > 0 {
                    reasons.push(format!(
                        "向量库 {} 里有 {} 行 chunk 正文为空（旧版本检索会丢掉这些命中）；\
                         请以 OCE_VECTOR_DEDUP_CONTENT=0 启动本版本补回正文（或重建索引），并确认 \
                         /admin/reports/storage 的 vector.content.last_error 为空后再降级",
                        file.display(),
                        check.empty_content_rows
                    ));
                }
            }
        }
        // 向量库必须确实是这个元数据库的向量：身份不符、空库 / 缺表、或就绪 blob 的向量覆盖率不足都拒绝。
        if check.is_some()
            && let Ok(DbTarget::Sqlite(Some(meta))) = parse_db_url(&settings.database.url)
            && let Some(why) = oce_vector::verify_vector_matches_meta(&file, &meta)?
        {
            reasons.push(why);
        }
        let blocker = (!reasons.is_empty()).then(|| reasons.join("；"));
        (Some(file), state, blocker)
    };
    if apply {
        if let Some(blocker) = &blocker {
            return Err(OceError::Conflict(blocker.clone()));
        }
        // 第二遍：读写连接执行（仍不创建文件、不切日志模式）。
        let pool = oce_db::connect_for_downgrade(&settings.database.url, true).await?;
        let done = oce_db::downgrade_to_v7(&pool, true).await;
        pool.close().await;
        report = done?;
    }
    Ok(DowngradeOutcome {
        db: report,
        vector_file,
        vector_content_state,
        blocker,
    })
}
