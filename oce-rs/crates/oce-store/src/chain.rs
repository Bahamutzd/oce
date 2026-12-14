//! `ChainRepository` 的 SQL 实现。对应 Python `sql_chain_repo.py`。

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use oce_core::OceResult;
use oce_core::chain::{Chain, ChainSummary};
use oce_core::ports::ChainRepository;
use sqlx::{QueryBuilder, Row};
use uuid::Uuid;

use crate::conn::{Conn, IN_BATCH, Shared, acquire, batches, on, push_in_list, qb, rows_per_batch};

pub struct SqlChainRepository {
    pub(crate) shared: Arc<Shared>,
}

pub(crate) async fn load_members(
    conn: &mut Conn<'_>,
    chain_id: &str,
) -> OceResult<BTreeSet<String>> {
    let rows: Vec<String> = on!(conn, |c, Db| {
        let rows = qb!(Db; "SELECT blob_name FROM chain_members WHERE chain_id = {}"; chain_id)
            .build()
            .fetch_all(&mut *c)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(r.try_get::<String, _>(0)?);
        }
        Ok::<_, sqlx::Error>(out)
    })?;
    Ok(rows.into_iter().collect())
}

async fn insert_members(conn: &mut Conn<'_>, chain_id: &str, members: &[String]) -> OceResult<()> {
    for group in batches(members, rows_per_batch(2)) {
        on!(conn, |c, Db| {
            let mut qb =
                QueryBuilder::<Db>::new("INSERT INTO chain_members (chain_id, blob_name) ");
            qb.push_values(group.iter(), |mut b, name| {
                b.push_bind(chain_id).push_bind(name.as_str());
            });
            qb.push(" ON CONFLICT (chain_id, blob_name) DO NOTHING");
            qb.build().persistent(false).execute(&mut *c).await?;
            Ok::<_, sqlx::Error>(())
        })?;
    }
    Ok(())
}

async fn refresh_total_blobs(conn: &mut Conn<'_>, chain_id: &str) -> OceResult<()> {
    on!(conn, |c, Db| {
        qb!(Db; "UPDATE chains SET total_blobs = (SELECT COUNT(*) FROM chain_members WHERE chain_id = {}) \
                 WHERE chain_id = {}"; chain_id, chain_id)
        .build()
        .execute(&mut *c)
        .await?;
        Ok::<_, sqlx::Error>(())
    })
}

fn sorted_unique(names: &[String]) -> Vec<String> {
    names
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

#[async_trait]
impl ChainRepository for SqlChainRepository {
    async fn get(&self, chain_id: &str) -> OceResult<Option<Chain>> {
        acquire!(self.shared, conn);
        let head: Option<(i64, DateTime<Utc>, DateTime<Utc>)> = on!(&mut conn, |c, Db| {
            let row = qb!(Db; "SELECT version, created_at, updated_at FROM chains WHERE chain_id = {}"; chain_id)
                .build()
                .fetch_optional(&mut *c)
                .await?;
            row.map(|r| {
                Ok((
                    r.try_get("version")?,
                    r.try_get("created_at")?,
                    r.try_get("updated_at")?,
                ))
            })
            .transpose()
        })?;
        let Some((version, created_at, updated_at)) = head else {
            return Ok(None);
        };
        let members = load_members(&mut conn, chain_id).await?;
        Ok(Some(Chain {
            chain_id: chain_id.to_owned(),
            version: i32::try_from(version).unwrap_or(i32::MAX),
            members,
            created_at,
            updated_at,
        }))
    }

    async fn exists(&self, chain_id: &str) -> OceResult<bool> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            let row = qb!(Db; "SELECT 1 FROM chains WHERE chain_id = {}"; chain_id)
                .build()
                .fetch_optional(&mut *c)
                .await?;
            Ok::<_, sqlx::Error>(row.is_some())
        })
    }

    async fn create(&self, members: &[String]) -> OceResult<Chain> {
        acquire!(self.shared, conn);
        let unique = sorted_unique(members);
        let now = Utc::now();
        let chain_id = Uuid::new_v4().simple().to_string();
        let total = i64::try_from(unique.len()).unwrap_or(i64::MAX);
        on!(&mut conn, |c, Db| {
            qb!(Db; "INSERT INTO chains (chain_id, version, total_blobs, created_at, updated_at, last_used_at) \
                     VALUES ({}, 1, {}, {}, {}, {})"; chain_id.as_str(), total, now, now, now)
            .build()
            .execute(&mut *c)
            .await?;
            Ok::<_, sqlx::Error>(())
        })?;
        insert_members(&mut conn, &chain_id, &unique).await?;
        Ok(Chain {
            chain_id,
            version: 1,
            members: unique.into_iter().collect(),
            created_at: now,
            updated_at: now,
        })
    }

    async fn get_members(&self, chain_id: &str) -> OceResult<BTreeSet<String>> {
        acquire!(self.shared, conn);
        load_members(&mut conn, chain_id).await
    }

    /// 第一条语句就是对 chains 行的 `version = version + 1`：它先取得行写锁（SQLite 是库写锁），
    /// 并发的 checkpoint 因此串行执行，各自拿到唯一的新版本号，不会丢更新。
    async fn apply_checkpoint(
        &self,
        chain_id: &str,
        added: &[String],
        deleted: &[String],
    ) -> OceResult<Option<i32>> {
        acquire!(self.shared, conn);
        let now = Utc::now();
        let new_version: Option<i64> = on!(&mut conn, |c, Db| {
            let row = qb!(Db; "UPDATE chains SET version = version + 1, updated_at = {} \
                               WHERE chain_id = {} RETURNING version"; now, chain_id)
            .build()
            .fetch_optional(&mut *c)
            .await?;
            row.map(|r| r.try_get::<i64, _>(0)).transpose()
        })?;
        let Some(new_version) = new_version else {
            return Ok(None);
        };

        // 先加后删，与 `Chain::apply_checkpoint` 的语义一致。
        insert_members(&mut conn, chain_id, &sorted_unique(added)).await?;
        for group in batches(&sorted_unique(deleted), IN_BATCH) {
            on!(&mut conn, |c, Db| {
                let mut qb = QueryBuilder::<Db>::new("DELETE FROM chain_members WHERE chain_id = ");
                qb.push_bind(chain_id).push(" AND blob_name IN ");
                push_in_list(&mut qb, group);
                qb.build().execute(&mut *c).await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        refresh_total_blobs(&mut conn, chain_id).await?;
        Ok(Some(i32::try_from(new_version).unwrap_or(i32::MAX)))
    }

    async fn touch_members(&self, chain_id: &str) -> OceResult<()> {
        acquire!(self.shared, conn);
        let now = Utc::now();
        on!(&mut conn, |c, Db| {
            qb!(Db; "UPDATE blobs SET last_seen = {} \
                     WHERE blob_name IN (SELECT blob_name FROM chain_members WHERE chain_id = {})"; now, chain_id)
            .build()
            .execute(&mut *c)
            .await?;
            Ok::<_, sqlx::Error>(())
        })
    }

    async fn delete(&self, chain_id: &str) -> OceResult<()> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            qb!(Db; "DELETE FROM chain_members WHERE chain_id = {}"; chain_id)
                .build()
                .execute(&mut *c)
                .await?;
            qb!(Db; "DELETE FROM chains WHERE chain_id = {}"; chain_id)
                .build()
                .execute(&mut *c)
                .await?;
            Ok::<_, sqlx::Error>(())
        })
    }

    /// `max(updated_at, last_used_at) < now - ttl_days`。写成两个 `<` 的合取而不是 `MAX()`/`GREATEST()`，
    /// 两种方言同一份 SQL；`last_used_at` 为空（迁移前插入、未写该列的插入）时按 `updated_at`。
    async fn find_expired(&self, ttl_days: i64) -> OceResult<Vec<String>> {
        acquire!(self.shared, conn);
        let threshold = Utc::now() - Duration::days(ttl_days);
        on!(&mut conn, |c, Db| {
            let rows = qb!(Db; "SELECT chain_id FROM chains WHERE updated_at < {} \
                                AND COALESCE(last_used_at, updated_at) < {} ORDER BY updated_at"; threshold, threshold)
                .build()
                .fetch_all(&mut *c)
                .await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(r.try_get::<String, _>(0)?);
            }
            Ok::<_, sqlx::Error>(out)
        })
    }

    async fn touch_last_used(&self, chain_id: &str) -> OceResult<()> {
        acquire!(self.shared, conn);
        let now = Utc::now();
        on!(&mut conn, |c, Db| {
            qb!(Db; "UPDATE chains SET last_used_at = {} WHERE chain_id = {}"; now, chain_id)
                .build()
                .execute(&mut *c)
                .await?;
            Ok::<_, sqlx::Error>(())
        })
    }

    async fn list_summaries(&self) -> OceResult<Vec<ChainSummary>> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            let rows = sqlx::query(
                "SELECT chain_id, version, total_blobs, created_at, updated_at, last_used_at \
                 FROM chains ORDER BY created_at, chain_id",
            )
            .fetch_all(&mut *c)
            .await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                let updated_at: DateTime<Utc> = r.try_get("updated_at")?;
                // 列可空：迁移前或未写该列的插入按 updated_at（与过期判定的 COALESCE 一致）。
                let last_used_at: Option<DateTime<Utc>> = r.try_get("last_used_at")?;
                out.push(ChainSummary {
                    chain_id: r.try_get("chain_id")?,
                    version: r.try_get("version")?,
                    total_blobs: r.try_get("total_blobs")?,
                    created_at: r.try_get("created_at")?,
                    updated_at,
                    last_used_at: last_used_at.unwrap_or(updated_at),
                });
            }
            Ok::<_, sqlx::Error>(out)
        })
    }

    /// 先条件删除 chains 行（复核仍过期），删成了再删成员；外键 CASCADE 本就会清成员，显式删除让没开外键的环境也一致。
    async fn delete_if_expired(&self, chain_id: &str, cutoff: DateTime<Utc>) -> OceResult<bool> {
        acquire!(self.shared, conn);
        let deleted = on!(&mut conn, |c, Db| {
            let row = qb!(Db; "DELETE FROM chains WHERE chain_id = {} AND updated_at < {} \
                               AND COALESCE(last_used_at, updated_at) < {} RETURNING chain_id"; chain_id, cutoff, cutoff)
            .build()
            .fetch_optional(&mut *c)
            .await?;
            Ok::<_, sqlx::Error>(row.is_some())
        })?;
        if deleted {
            on!(&mut conn, |c, Db| {
                qb!(Db; "DELETE FROM chain_members WHERE chain_id = {}"; chain_id)
                    .build()
                    .execute(&mut *c)
                    .await?;
                Ok::<_, sqlx::Error>(())
            })?;
        }
        Ok(deleted)
    }

    /// 先锁链行（PostgreSQL `FOR UPDATE`；SQLite 写事务本就独占），再读成员、删成员与链。加锁顺序与 checkpoint 相同
    /// （先链行、后成员），不会交错死锁；并发推进要么整个排在前面（读到的是新名单），要么排在后面（链已不存在）。
    async fn delete_returning_members(&self, chain_id: &str) -> OceResult<Option<Vec<String>>> {
        acquire!(self.shared, conn);
        let pg = matches!(conn, Conn::Pg(_));
        let found = on!(&mut conn, |c, Db| {
            let mut qb = QueryBuilder::<Db>::new("SELECT chain_id FROM chains WHERE chain_id = ");
            qb.push_bind(chain_id);
            if pg {
                qb.push(" FOR UPDATE");
            }
            Ok::<_, sqlx::Error>(qb.build().fetch_optional(&mut *c).await?.is_some())
        })?;
        if !found {
            return Ok(None);
        }
        let members: Vec<String> = load_members(&mut conn, chain_id)
            .await?
            .into_iter()
            .collect();
        on!(&mut conn, |c, Db| {
            qb!(Db; "DELETE FROM chain_members WHERE chain_id = {}"; chain_id)
                .build()
                .execute(&mut *c)
                .await?;
            qb!(Db; "DELETE FROM chains WHERE chain_id = {}"; chain_id)
                .build()
                .execute(&mut *c)
                .await?;
            Ok::<_, sqlx::Error>(())
        })?;
        Ok(Some(members))
    }

    /// 需要客户端处理的成员：blobs 表里没有的，以及虽已登记但状态不是 `ready` 的（`pending` / `error`：
    /// 例如查缺之后被清理、又被别的上传请求重新登记却没嵌入成功）。走 `chain_members` 主键（chain_id 前缀）与
    /// `blobs` 主键逐行探测，只读；4.5 万成员的链约几十毫秒，远小于同一事务里 `touch_members` 的整链 UPDATE。
    async fn missing_members(&self, chain_id: &str, limit: i64) -> OceResult<Vec<String>> {
        acquire!(self.shared, conn);
        on!(&mut conn, |c, Db| {
            let rows = qb!(Db; "SELECT cm.blob_name FROM chain_members cm WHERE cm.chain_id = {} \
                                AND NOT EXISTS (SELECT 1 FROM blobs b WHERE b.blob_name = cm.blob_name \
                                AND b.status = 'ready') \
                                ORDER BY cm.blob_name LIMIT {}"; chain_id, limit)
            .build()
            .fetch_all(&mut *c)
            .await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(r.try_get::<String, _>(0)?);
            }
            Ok::<_, sqlx::Error>(out)
        })
    }
}
