//! 模型分组管理用例（设计文档 §6）：分组 CRUD、启用校验、凭据入组的维度校验。
//!
//! 存储层只保证 kind 一致、分组存在、同名/启用冲突；与「运行配置」相关的校验
//! （嵌入维度等于向量库维度、组内有可用渠道）依赖应用层信息，放在这里。

use std::sync::Arc;

use oce_core::credentials::{
    CredentialAdminStore, CredentialCreate, CredentialPatch, CredentialRecord,
    ModelGroupAdminStore, ModelGroupCreate, ModelGroupPatch, ModelGroupRecord,
    purpose_allows_index, purpose_allows_query,
};
use oce_core::{OceError, OceResult};

const STATUS_ACTIVE: &str = "active";

/// 嵌入配置里的字符预算默认值（`Settings.embedding`）：分组/渠道没填时运行时回落到它们，校验按同样规则合并。
#[derive(Debug, Clone, Copy)]
pub(crate) struct EmbedDefaults {
    pub max_input_chars: i64,
    pub input_overlap_chars: i64,
    pub max_batch_chars: i64,
}

pub(crate) struct ModelGroupService {
    groups: Arc<dyn ModelGroupAdminStore>,
    credentials: Arc<dyn CredentialAdminStore>,
    /// 向量库稠密维度（`MILVUS_DENSE_DIM`）：嵌入分组启用时必须一致。
    dense_dim: i64,
    defaults: EmbedDefaults,
}

/// 请求体字段校验失败（422），路径形如 `["body", field]`。
fn field_invalid(field: &str, message: impl Into<String>) -> OceError {
    OceError::Validation {
        message: message.into(),
        code: "VALIDATION_ERROR".into(),
        details: [("loc".to_string(), serde_json::json!(["body", field]))].into(),
    }
}

fn not_found() -> OceError {
    OceError::NotFound("model group not found".to_owned())
}

fn blank(value: &str) -> bool {
    value.trim().is_empty()
}

/// 有效窗口 / 批字符预算：值缺省或 <=0 时回落默认，与运行时一致。
fn effective_input(value: Option<i64>, default: i64) -> i64 {
    value.filter(|v| *v > 0).unwrap_or(default)
}

impl ModelGroupService {
    pub(crate) fn new(
        groups: Arc<dyn ModelGroupAdminStore>,
        credentials: Arc<dyn CredentialAdminStore>,
        dense_dim: i64,
        defaults: EmbedDefaults,
    ) -> Self {
        Self {
            groups,
            credentials,
            dense_dim,
            defaults,
        }
    }

    /// 嵌入分组字符预算：窗口 > 0、重叠 >= 0 且 < 窗口（对合并后的有效值，缺省回落 Settings）。
    fn check_windows(
        &self,
        max_input_chars: Option<i64>,
        input_overlap_chars: Option<i64>,
    ) -> OceResult<()> {
        if max_input_chars.is_some_and(|v| v <= 0) {
            return Err(field_invalid(
                "max_input_chars",
                "max_input_chars 必须为正整数",
            ));
        }
        if input_overlap_chars.is_some_and(|v| v < 0) {
            return Err(field_invalid(
                "input_overlap_chars",
                "input_overlap_chars 不能为负数",
            ));
        }
        let window = effective_input(max_input_chars, self.defaults.max_input_chars);
        let overlap = input_overlap_chars.unwrap_or(self.defaults.input_overlap_chars);
        if overlap >= window {
            return Err(field_invalid(
                "input_overlap_chars",
                format!("重叠字符数 {overlap} 必须小于窗口 max_input_chars {window}"),
            ));
        }
        Ok(())
    }

    /// 渠道有效 max_batch_chars（渠道值，缺省回落 Settings）必须 >= 分组有效窗口，否则运行时会排除该渠道。
    fn check_batch_budget(
        &self,
        group_input_chars: Option<i64>,
        channel_batch_chars: Option<i64>,
    ) -> OceResult<()> {
        let window = effective_input(group_input_chars, self.defaults.max_input_chars);
        let batch = effective_input(channel_batch_chars, self.defaults.max_batch_chars);
        if batch < window {
            return Err(field_invalid(
                "max_batch_chars",
                format!("渠道 max_batch_chars {batch} 小于分组 max_input_chars {window}"),
            ));
        }
        Ok(())
    }

    /// 分组窗口变化时，组内启用渠道的批预算都要仍然 >= 新窗口。
    async fn check_group_channels_batch(
        &self,
        group_id: i64,
        group_input_chars: Option<i64>,
    ) -> OceResult<()> {
        for c in self.credentials.list().await? {
            if c.group_id == Some(group_id) && c.status == STATUS_ACTIVE {
                self.check_batch_budget(group_input_chars, c.max_batch_chars)
                    .map_err(|e| match e {
                        OceError::Validation { message, .. } => field_invalid(
                            "max_input_chars",
                            format!("渠道 {} ({}): {message}", c.id, c.name),
                        ),
                        other => other,
                    })?;
            }
        }
        Ok(())
    }

    pub(crate) async fn list(&self) -> OceResult<Vec<ModelGroupRecord>> {
        self.groups.list_groups().await
    }

    async fn find(&self, group_id: i64) -> OceResult<Option<ModelGroupRecord>> {
        Ok(self
            .groups
            .list_groups()
            .await?
            .into_iter()
            .find(|g| g.id == group_id))
    }

    pub(crate) async fn create(&self, mut data: ModelGroupCreate) -> OceResult<ModelGroupRecord> {
        if blank(&data.name) {
            return Err(field_invalid("name", "name must not be empty"));
        }
        if blank(&data.model) {
            return Err(field_invalid("model", "model must not be empty"));
        }
        if data.kind == "embed" {
            match data.dimensions {
                None => return Err(field_invalid("dimensions", "embed 分组必须指定 dimensions")),
                Some(d) if d <= 0 => {
                    return Err(field_invalid("dimensions", "dimensions 必须为正整数"));
                }
                _ => {}
            }
        }
        if data.kind == "embed" {
            self.check_windows(data.max_input_chars, data.input_overlap_chars)?;
        }
        // 新分组还没有渠道，不可能直接启用：先建后加渠道再启用。
        if data.status.as_deref() == Some(STATUS_ACTIVE) {
            return Err(field_invalid(
                "status",
                "分组没有可用渠道，请先创建分组并添加渠道后再启用",
            ));
        }
        // 创建时空白查询指令存 NULL。
        data.query_instruction = data.query_instruction.filter(|v| !blank(v));
        self.groups.create_group(data).await
    }

    pub(crate) async fn update(
        &self,
        group_id: i64,
        mut changes: ModelGroupPatch,
    ) -> OceResult<ModelGroupRecord> {
        let current = self.find(group_id).await?.ok_or_else(not_found)?;
        for (field, value) in [("name", &changes.name), ("model", &changes.model)] {
            if value.as_deref().is_some_and(blank) {
                return Err(field_invalid(field, format!("{field} must not be empty")));
            }
        }
        if changes.dimensions.is_some_and(|d| d <= 0) {
            return Err(field_invalid("dimensions", "dimensions 必须为正整数"));
        }
        // 先构造「更新后分组」（补丁合并现有值），之后所有校验都基于它。
        let mut merged = current.clone();
        if let Some(v) = changes.dimensions {
            merged.dimensions = Some(v);
        }
        if let Some(v) = changes.max_input_chars {
            merged.max_input_chars = Some(v);
        }
        if let Some(v) = changes.input_overlap_chars {
            merged.input_overlap_chars = Some(v);
        }
        if let Some(v) = &changes.status {
            merged.status.clone_from(v);
        }
        let is_embed = current.kind == "embed";
        let window_changed =
            changes.max_input_chars.is_some() || changes.input_overlap_chars.is_some();
        // 普通字段合法性：无论最终是否启用都检查。
        if is_embed && window_changed {
            self.check_windows(merged.max_input_chars, merged.input_overlap_chars)?;
        }
        // 补丁里 `None` 表示不改，无法表达「清空」，所以空白统一写成空串；运行时把空串当作未设置。
        if let Some(v) = changes.query_instruction.as_mut()
            && blank(v)
        {
            v.clear();
        }
        // 只有最终仍为 active（新启用，或本就启用且改了运行相关字段）才做启用相关校验；
        // 停用（含带完整表单字段的停用请求）只做上面的普通合法性检查。
        let becomes_active = changes.status.as_deref() == Some(STATUS_ACTIVE);
        let runtime_edit = changes.dimensions.is_some() || window_changed;
        if merged.status == STATUS_ACTIVE && (becomes_active || runtime_edit) {
            self.validate_activation(&merged).await?;
            if is_embed && changes.max_input_chars.is_some() {
                self.check_group_channels_batch(group_id, merged.max_input_chars)
                    .await?;
            }
        }
        self.groups
            .update_group(group_id, changes)
            .await?
            .ok_or_else(not_found)
    }

    pub(crate) async fn delete(&self, group_id: i64) -> OceResult<()> {
        if self.groups.delete_group(group_id).await? {
            Ok(())
        } else {
            Err(not_found())
        }
    }

    /// 启用不自动热加载：面板启用后会再调用 `/admin/credentials/reload`。
    pub(crate) async fn activate(&self, group_id: i64) -> OceResult<ModelGroupRecord> {
        let current = self.find(group_id).await?.ok_or_else(not_found)?;
        self.validate_activation(&current).await?;
        self.groups
            .activate_group(group_id)
            .await?
            .ok_or_else(not_found)
    }

    /// 启用前提：嵌入维度与向量库一致；组内至少一个 active 且 endpoint、model 都非空的渠道。
    ///
    /// `group` 必须是「更新后」的完整分组（PATCH 路径已合并补丁），窗口、重叠、维度都取它自己的值。
    async fn validate_activation(&self, group: &ModelGroupRecord) -> OceResult<()> {
        let max_input_chars = group.max_input_chars;
        if group.kind == "embed" {
            self.check_windows(max_input_chars, group.input_overlap_chars)?;
            match group.dimensions {
                Some(d) if d == self.dense_dim => {}
                Some(d) => {
                    return Err(field_invalid(
                        "dimensions",
                        format!("分组维度 {d} 与向量库维度 {} 不一致", self.dense_dim),
                    ));
                }
                None => return Err(field_invalid("dimensions", "embed 分组缺少 dimensions")),
            }
        }
        // 与运行时 build_pool 一致：active、endpoint 与 model 非空，嵌入还要求有效批预算 >= 分组窗口，
        // 且检索与建索引两条路径各自至少有一个渠道（渠道用途可以只选其一）。
        let mut excluded = Vec::new();
        let (mut for_query, mut for_index) = (false, false);
        for c in self.credentials.list().await? {
            if c.group_id != Some(group.id) || !is_usable_channel(&c) {
                continue;
            }
            if group.kind != "embed" {
                return Ok(());
            }
            if let Err(e) = self.check_batch_budget(max_input_chars, c.max_batch_chars) {
                let reason = match e {
                    OceError::Validation { message, .. } => message,
                    other => other.to_string(),
                };
                excluded.push(format!("渠道 {} ({}): {reason}", c.id, c.name));
                continue;
            }
            for_query |= purpose_allows_query(&c.purpose);
            for_index |= purpose_allows_index(&c.purpose);
            if for_query && for_index {
                return Ok(());
            }
        }
        if for_query || for_index {
            let path = if for_query { "建索引" } else { "检索" };
            return Err(field_invalid(
                "status",
                format!("分组没有可用于{path}的渠道（检查渠道的用途）"),
            ));
        }
        if excluded.is_empty() {
            Err(field_invalid("status", "分组没有可用渠道"))
        } else {
            Err(field_invalid(
                "status",
                format!(
                    "分组没有可用渠道（以下渠道因字符预算被排除）：{}",
                    excluded.join("；")
                ),
            ))
        }
    }

    /// 凭据加入嵌入分组时：凭据填了 `dimensions` 必须等于分组维度。
    ///
    /// `existing` 为被更新/复制的源行（创建时为 `None`）；补丁里没给的字段按源行的有效值判断，
    /// 所以「只改维度」「复制后继承分组」同样会被校验。分组不存在由存储层报错，这里放行。
    async fn check_credential_dimensions(
        &self,
        existing: Option<&CredentialRecord>,
        group_id: Option<i64>,
        dimensions: Option<i64>,
        max_batch_chars: Option<i64>,
        active: bool,
    ) -> OceResult<()> {
        let group_id = match group_id {
            Some(0) => None,
            Some(id) => Some(id),
            None => existing.and_then(|e| e.group_id),
        };
        let Some(group_id) = group_id else {
            return Ok(());
        };
        let Some(group) = self.find(group_id).await? else {
            return Ok(());
        };
        if group.kind != "embed" {
            return Ok(());
        }
        if let Some(dimensions) = dimensions.or(existing.and_then(|e| e.dimensions))
            && let Some(group_dims) = group.dimensions
            && group_dims != dimensions
        {
            return Err(field_invalid(
                "dimensions",
                format!("凭据维度 {dimensions} 与分组维度 {group_dims} 不一致"),
            ));
        }
        // 停用渠道不参与运行，不检查批预算；转为 active 时（含创建/复制即 active）再检查。
        if !active {
            return Ok(());
        }
        self.check_batch_budget(
            group.max_input_chars,
            max_batch_chars.or(existing.and_then(|e| e.max_batch_chars)),
        )
    }

    pub(crate) async fn check_create(&self, data: &CredentialCreate) -> OceResult<()> {
        if data.group_id.is_none() {
            return Ok(());
        }
        self.check_credential_dimensions(
            None,
            data.group_id,
            data.dimensions,
            data.max_batch_chars,
            data.status.as_deref().is_none_or(|s| s == STATUS_ACTIVE),
        )
        .await
    }

    /// 更新与复制共用；源行不存在时放行，由存储层返回 `None`（404）。
    pub(crate) async fn check_patch(
        &self,
        credential_id: i64,
        changes: &CredentialPatch,
    ) -> OceResult<()> {
        if changes.group_id.is_none()
            && changes.dimensions.is_none()
            && changes.max_batch_chars.is_none()
            && changes.status.is_none()
        {
            return Ok(());
        }
        let Some(existing) = self
            .credentials
            .list()
            .await?
            .into_iter()
            .find(|c| c.id == credential_id)
        else {
            return Ok(());
        };
        self.check_credential_dimensions(
            Some(&existing),
            changes.group_id,
            changes.dimensions,
            changes.max_batch_chars,
            changes
                .status
                .as_deref()
                .unwrap_or(existing.status.as_str())
                == STATUS_ACTIVE,
        )
        .await
    }
}

fn is_usable_channel(c: &CredentialRecord) -> bool {
    let set = |v: &Option<String>| v.as_deref().is_some_and(|s| !blank(s));
    c.status == STATUS_ACTIVE && set(&c.endpoint) && set(&c.model)
}

#[cfg(test)]
mod tests {
    use oce_credentials::SqlCredentialStore;

    use super::*;

    const DIM: i64 = 8;
    static NEXT_KEY: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

    async fn service() -> ModelGroupService {
        let pool = oce_db::connect_and_migrate("sqlite+aiosqlite:///:memory:", 1, 0)
            .await
            .expect("sqlite memory db");
        let store = Arc::new(SqlCredentialStore::new(pool));
        ModelGroupService::new(
            store.clone(),
            store,
            DIM,
            EmbedDefaults {
                max_input_chars: 1000,
                input_overlap_chars: 100,
                max_batch_chars: 4000,
            },
        )
    }

    fn embed_group(name: &str, dimensions: Option<i64>) -> ModelGroupCreate {
        ModelGroupCreate {
            kind: "embed".into(),
            name: name.into(),
            model: "m".into(),
            dimensions,
            ..Default::default()
        }
    }

    fn channel(
        group_id: Option<i64>,
        endpoint: Option<&str>,
        model: Option<&str>,
    ) -> CredentialCreate {
        CredentialCreate {
            kind: "embed".into(),
            name: "c".into(),
            // (kind, model, api_key) 唯一：每次生成不同的 key。
            api_key: format!(
                "sk-test-{}",
                NEXT_KEY.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ),
            endpoint: endpoint.map(Into::into),
            model: model.map(Into::into),
            group_id,
            ..Default::default()
        }
    }

    fn loc(err: &OceError) -> Option<serde_json::Value> {
        match err {
            OceError::Validation { details, .. } => details.get("loc").cloned(),
            _ => None,
        }
    }

    #[tokio::test]
    async fn create_validates_required_fields() {
        let s = service().await;
        let err = s.create(embed_group("g", None)).await.unwrap_err();
        assert_eq!(loc(&err), Some(serde_json::json!(["body", "dimensions"])));
        let err = s.create(embed_group("  ", Some(DIM))).await.unwrap_err();
        assert_eq!(loc(&err), Some(serde_json::json!(["body", "name"])));
        let mut data = embed_group("g", Some(DIM));
        data.model = String::new();
        assert!(matches!(
            s.create(data).await,
            Err(OceError::Validation { .. })
        ));
        // rerank 不需要 dimensions
        let rerank = ModelGroupCreate {
            kind: "rerank".into(),
            name: "r".into(),
            model: "rm".into(),
            ..Default::default()
        };
        assert!(s.create(rerank).await.is_ok());
    }

    #[tokio::test]
    async fn blank_query_instruction_is_normalized() {
        let s = service().await;
        let mut data = embed_group("g", Some(DIM));
        data.query_instruction = Some("   ".into());
        let g = s.create(data).await.unwrap();
        assert_eq!(g.query_instruction, None);
        let patch = ModelGroupPatch {
            query_instruction: Some("Instruct: x".into()),
            ..Default::default()
        };
        let g = s.update(g.id, patch).await.unwrap();
        assert_eq!(g.query_instruction.as_deref(), Some("Instruct: x"));
        let patch = ModelGroupPatch {
            query_instruction: Some("  ".into()),
            ..Default::default()
        };
        let g = s.update(g.id, patch).await.unwrap();
        assert_eq!(g.query_instruction.as_deref(), Some(""));
    }

    #[tokio::test]
    async fn activate_requires_matching_dimensions_and_usable_channel() {
        let s = service().await;
        let bad = s.create(embed_group("bad", Some(DIM + 1))).await.unwrap();
        let err = s.activate(bad.id).await.unwrap_err();
        assert!(err.to_string().contains("不一致"), "{err}");

        let g = s.create(embed_group("ok", Some(DIM))).await.unwrap();
        let err = s.activate(g.id).await.unwrap_err();
        assert!(err.to_string().contains("没有可用渠道"), "{err}");

        // endpoint 或 model 为空的渠道不算可用
        s.credentials
            .create(channel(Some(g.id), None, Some("m")))
            .await
            .unwrap();
        s.credentials
            .create(channel(Some(g.id), Some("http://x"), Some(" ")))
            .await
            .unwrap();
        assert!(s.activate(g.id).await.is_err());
        s.credentials
            .create(channel(Some(g.id), Some("http://x/v1"), Some("m")))
            .await
            .unwrap();
        let active = s.activate(g.id).await.unwrap();
        assert_eq!(active.status, "active");
        assert!(matches!(s.activate(9999).await, Err(OceError::NotFound(_))));
    }

    #[tokio::test]
    async fn activate_requires_a_usable_channel_for_each_path() {
        let s = service().await;
        let g = s.create(embed_group("g", Some(DIM))).await.unwrap();
        s.credentials
            .create(CredentialCreate {
                purpose: Some("query".into()),
                ..channel(Some(g.id), Some("http://x/v1"), Some("m"))
            })
            .await
            .unwrap();
        let err = s.activate(g.id).await.unwrap_err();
        assert!(err.to_string().contains("建索引"), "{err}");
        s.credentials
            .create(CredentialCreate {
                purpose: Some("index".into()),
                ..channel(Some(g.id), Some("http://y/v1"), Some("m"))
            })
            .await
            .unwrap();
        assert_eq!(s.activate(g.id).await.unwrap().status, "active");
    }

    #[tokio::test]
    async fn patch_status_active_goes_through_activation_checks() {
        let s = service().await;
        let g = s.create(embed_group("g", Some(DIM))).await.unwrap();
        let to_active = ModelGroupPatch {
            status: Some("active".into()),
            ..Default::default()
        };
        assert!(matches!(
            s.update(g.id, to_active.clone()).await,
            Err(OceError::Validation { .. })
        ));
        s.credentials
            .create(channel(Some(g.id), Some("http://x"), Some("m")))
            .await
            .unwrap();
        // 同一个补丁里把维度改错也要被拒绝
        let wrong = ModelGroupPatch {
            dimensions: Some(DIM + 2),
            ..to_active.clone()
        };
        assert!(s.update(g.id, wrong).await.is_err());
        assert_eq!(s.update(g.id, to_active).await.unwrap().status, "active");
        assert!(matches!(
            s.update(777, ModelGroupPatch::default()).await,
            Err(OceError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn delete_maps_not_found_and_conflict() {
        let s = service().await;
        assert!(matches!(s.delete(5).await, Err(OceError::NotFound(_))));
        let g = s.create(embed_group("g", Some(DIM))).await.unwrap();
        let cred = s
            .credentials
            .create(channel(Some(g.id), Some("http://x"), Some("m")))
            .await
            .unwrap();
        assert!(matches!(
            s.delete(g.id).await,
            Err(OceError::CredentialConflict(_))
        ));
        s.credentials.delete(cred.id).await.unwrap();
        s.delete(g.id).await.unwrap();
    }

    #[tokio::test]
    async fn credential_dimensions_must_match_group() {
        let s = service().await;
        let g = s.create(embed_group("g", Some(DIM))).await.unwrap();
        let mut bad = channel(Some(g.id), Some("http://x"), Some("m"));
        bad.dimensions = Some(DIM + 1);
        let err = s.check_create(&bad).await.unwrap_err();
        assert_eq!(loc(&err), Some(serde_json::json!(["body", "dimensions"])));
        let mut good = bad.clone();
        good.dimensions = Some(DIM);
        s.check_create(&good).await.unwrap();

        // 未入组、维度不符的凭据：以补丁加入组时按源行维度校验；group_id=0 不校验
        let mut loose = channel(None, Some("http://x"), Some("m"));
        loose.dimensions = Some(DIM + 1);
        let rec = s.credentials.create(loose).await.unwrap();
        let join = CredentialPatch {
            group_id: Some(g.id),
            ..Default::default()
        };
        assert!(s.check_patch(rec.id, &join).await.is_err());
        let leave = CredentialPatch {
            group_id: Some(0),
            dimensions: Some(DIM + 1),
            ..Default::default()
        };
        s.check_patch(rec.id, &leave).await.unwrap();
        let fixed = CredentialPatch {
            group_id: Some(g.id),
            dimensions: Some(DIM),
            ..Default::default()
        };
        s.check_patch(rec.id, &fixed).await.unwrap();
        // 源不存在放行（由存储层返回 404）
        s.check_patch(4242, &join).await.unwrap();
    }

    #[tokio::test]
    async fn group_windows_validated_on_create_and_update() {
        let s = service().await;
        let mut bad = embed_group("a", Some(DIM));
        bad.max_input_chars = Some(100);
        bad.input_overlap_chars = Some(100);
        let err = s.create(bad).await.unwrap_err();
        assert_eq!(
            loc(&err),
            Some(serde_json::json!(["body", "input_overlap_chars"]))
        );
        // 只给窗口，重叠回落默认 100：窗口 50 非法
        let mut bad = embed_group("b", Some(DIM));
        bad.max_input_chars = Some(50);
        assert!(s.create(bad).await.is_err());
        let mut neg = embed_group("c", Some(DIM));
        neg.input_overlap_chars = Some(-1);
        assert!(s.create(neg).await.is_err());
        let mut zero = embed_group("d", Some(DIM));
        zero.max_input_chars = Some(0);
        assert!(s.create(zero).await.is_err());

        let g = s.create(embed_group("ok", Some(DIM))).await.unwrap();
        s.credentials
            .create(channel(Some(g.id), Some("http://x"), Some("m")))
            .await
            .unwrap();
        s.activate(g.id).await.unwrap();
        // 已启用分组 PATCH 出非法组合：写库前 422
        let patch = ModelGroupPatch {
            max_input_chars: Some(100),
            input_overlap_chars: Some(100),
            ..Default::default()
        };
        assert!(s.update(g.id, patch).await.is_err());
        // 单改重叠：与回落窗口 1000 合并
        let patch = ModelGroupPatch {
            input_overlap_chars: Some(1000),
            ..Default::default()
        };
        assert!(s.update(g.id, patch).await.is_err());
        let patch = ModelGroupPatch {
            max_input_chars: Some(500),
            input_overlap_chars: Some(50),
            ..Default::default()
        };
        let g = s.update(g.id, patch).await.unwrap();
        assert_eq!(g.max_input_chars, Some(500));
        // 单改窗口小于已存重叠 50
        let patch = ModelGroupPatch {
            max_input_chars: Some(40),
            ..Default::default()
        };
        assert!(s.update(g.id, patch).await.is_err());
    }

    #[tokio::test]
    async fn channel_batch_budget_must_cover_group_window() {
        let s = service().await;
        let mut data = embed_group("g", Some(DIM));
        data.max_input_chars = Some(2000);
        let g = s.create(data).await.unwrap();
        // 渠道缺省回落 4000 >= 2000：通过
        s.check_create(&channel(Some(g.id), Some("http://x"), Some("m")))
            .await
            .unwrap();
        let mut small = channel(Some(g.id), Some("http://x"), Some("m"));
        small.max_batch_chars = Some(1500);
        let err = s.check_create(&small).await.unwrap_err();
        assert_eq!(
            loc(&err),
            Some(serde_json::json!(["body", "max_batch_chars"]))
        );
        let rec = s
            .credentials
            .create(channel(Some(g.id), Some("http://x"), Some("m")))
            .await
            .unwrap();
        let shrink = CredentialPatch {
            max_batch_chars: Some(1999),
            ..Default::default()
        };
        assert!(s.check_patch(rec.id, &shrink).await.is_err());
        // 分组窗口调大到超过渠道有效批预算（回落 4000）：分组需处于启用状态才检查渠道
        s.activate(g.id).await.unwrap();
        let grow = ModelGroupPatch {
            max_input_chars: Some(5000),
            input_overlap_chars: Some(10),
            ..Default::default()
        };
        assert!(s.update(g.id, grow).await.is_err());
    }

    #[tokio::test]
    async fn reactivating_channel_and_group_activation_respect_batch_budget() {
        let s = service().await;
        let g = s.create(embed_group("g", Some(DIM))).await.unwrap();
        // 渠道批预算 1500，分组窗口默认 1000：加入时通过；停用后分组窗口调到 2000（只查启用渠道，放行）
        let mut small = channel(Some(g.id), Some("http://x"), Some("m"));
        small.max_batch_chars = Some(1500);
        let rec = s.credentials.create(small).await.unwrap();
        let disable = CredentialPatch {
            status: Some("disabled".into()),
            ..Default::default()
        };
        // 停用本身不受批预算影响
        s.check_patch(rec.id, &disable).await.unwrap();
        s.credentials.update(rec.id, disable).await.unwrap();
        let grow = ModelGroupPatch {
            max_input_chars: Some(2000),
            input_overlap_chars: Some(10),
            ..Default::default()
        };
        s.update(g.id, grow).await.unwrap();
        // 只改 status 为 active：重新检查批预算
        let enable = CredentialPatch {
            status: Some("active".into()),
            ..Default::default()
        };
        let err = s.check_patch(rec.id, &enable).await.unwrap_err();
        assert_eq!(
            loc(&err),
            Some(serde_json::json!(["body", "max_batch_chars"]))
        );
        // 创建即 active 同样检查；创建为 disabled 放行
        let mut created = channel(Some(g.id), Some("http://x"), Some("m"));
        created.max_batch_chars = Some(1500);
        assert!(s.check_create(&created).await.is_err());
        created.status = Some("disabled".into());
        s.check_create(&created).await.unwrap();

        // 分组启用：唯一渠道因字符预算被排除 -> 422 并说明原因。
        // 存储层若也在写事务里拒绝了这种状态（更严格），就无法构造该前提，跳过这一段。
        let reenabled = s
            .credentials
            .update(
                rec.id,
                CredentialPatch {
                    status: Some("active".into()),
                    ..Default::default()
                },
            )
            .await
            .is_ok();
        if reenabled {
            let err = s.activate(g.id).await.unwrap_err();
            let text = err.to_string();
            assert!(
                text.contains("没有可用渠道") && text.contains("字符预算"),
                "{text}"
            );
        }
        // 补一个预算足够的渠道后可启用
        let mut ok = channel(Some(g.id), Some("http://x"), Some("m"));
        ok.max_batch_chars = Some(3000);
        s.credentials.create(ok).await.unwrap();
        assert_eq!(s.activate(g.id).await.unwrap().status, "active");
    }

    fn active_embed_patch() -> ModelGroupCreate {
        let mut data = embed_group("g", Some(DIM));
        data.max_input_chars = Some(1000);
        data.input_overlap_chars = Some(400);
        data
    }

    #[tokio::test]
    async fn patch_activation_uses_merged_window_and_overlap() {
        let s = service().await;
        let g = s.create(active_embed_patch()).await.unwrap();
        s.credentials
            .create(channel(Some(g.id), Some("http://x"), Some("m")))
            .await
            .unwrap();
        // 同一个补丁里改窗口、重叠并启用：按新重叠 100 与新窗口 200 判断
        let patch = ModelGroupPatch {
            status: Some("active".into()),
            max_input_chars: Some(200),
            input_overlap_chars: Some(100),
            ..Default::default()
        };
        let g = s.update(g.id, patch).await.unwrap();
        assert_eq!(
            (g.status.as_str(), g.max_input_chars),
            ("active", Some(200))
        );
        // 只改窗口为 50 时，旧重叠 100 >= 50 仍被拒绝
        let patch = ModelGroupPatch {
            max_input_chars: Some(50),
            ..Default::default()
        };
        assert!(s.update(g.id, patch).await.is_err());
    }

    #[tokio::test]
    async fn disabling_group_skips_activation_checks() {
        let s = service().await;
        let g = s.create(embed_group("g", Some(DIM))).await.unwrap();
        let cred = s
            .credentials
            .create(channel(Some(g.id), Some("http://x"), Some("m")))
            .await
            .unwrap();
        s.activate(g.id).await.unwrap();
        // 渠道移出后，带完整表单字段（含与向量库不同的维度）的停用请求仍可停用
        s.credentials.delete(cred.id).await.unwrap();
        let patch = ModelGroupPatch {
            status: Some("disabled".into()),
            dimensions: Some(DIM * 2),
            max_input_chars: Some(1000),
            input_overlap_chars: Some(100),
            ..Default::default()
        };
        let g = s.update(g.id, patch).await.unwrap();
        assert_eq!(
            (g.status.as_str(), g.dimensions),
            ("disabled", Some(DIM * 2))
        );
        // 停用时窗口仍做普通合法性检查
        let bad = ModelGroupPatch {
            status: Some("disabled".into()),
            max_input_chars: Some(100),
            input_overlap_chars: Some(100),
            ..Default::default()
        };
        assert!(s.update(g.id, bad).await.is_err());
        // 已启用分组只改维度（仍启用）依旧要等于向量库维度
        let g2 = s.create(embed_group("g2", Some(DIM))).await.unwrap();
        s.credentials
            .create(channel(Some(g2.id), Some("http://x"), Some("m")))
            .await
            .unwrap();
        s.activate(g2.id).await.unwrap();
        let wrong = ModelGroupPatch {
            dimensions: Some(DIM * 2),
            ..Default::default()
        };
        assert!(s.update(g2.id, wrong).await.is_err());
    }
}
