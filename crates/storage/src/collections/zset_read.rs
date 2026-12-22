use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

impl StorageEngine {
    /// 扫描 score 索引, 按序返回全部 (member, score); rev 时反转.
    async fn zset_ordered(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Vec<(Vec<u8>, f64)>, RegistryError> {
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let prefix = ks::zscore_prefix(key);
        let mut out: Vec<(Vec<u8>, f64)> = Vec::new();
        self.table_scan_prefix_engine(db, table, root, &prefix, &mut |k, _v| {
            if let Some((_, score8, member)) = ks::split_zscore(k) {
                out.push((member.to_vec(), ks::decode_f64_ordered(score8)));
            }
            ControlFlow::Continue(())
        })
        .await?;
        Ok(out)
    }

    /// ZRANGE / ZREVRANGE (按 rank, 含负索引, end inclusive).
    pub async fn zset_range(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        start: i64,
        end: i64,
        rev: bool,
    ) -> Result<Vec<(Vec<u8>, f64)>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_ZSET).await?;
        let mut all = self.zset_ordered(db, table, key).await?;
        if rev {
            all.reverse();
        }
        let len = all.len() as i64;
        if len == 0 {
            return Ok(vec![]);
        }
        let mut s = if start < 0 { len + start } else { start };
        let mut e = if end < 0 { len + end } else { end };
        if s < 0 {
            s = 0;
        }
        if e >= len {
            e = len - 1;
        }
        if s > e {
            return Ok(vec![]);
        }
        Ok(all[s as usize..=e as usize].to_vec())
    }

    /// ZRANGEBYSCORE min max (含端, 有序). 负无穷/正无穷由 caller 传 f64::INFINITY.
    pub async fn zset_range_by_score(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        min: f64,
        max: f64,
    ) -> Result<Vec<(Vec<u8>, f64)>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_ZSET).await?;
        let all = self.zset_ordered(db, table, key).await?;
        Ok(all
            .into_iter()
            .filter(|(_, sc)| *sc >= min && *sc <= max)
            .collect())
    }

    /// ZRANK / ZREVRANK: member 的排名 (0-based), None = 不存在.
    pub async fn zset_rank(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        member: &[u8],
        rev: bool,
    ) -> Result<Option<i64>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_ZSET).await?;
        let all = self.zset_ordered(db, table, key).await?;
        let n = all.len();
        for (i, (m, _)) in all.iter().enumerate() {
            if m.as_slice() == member {
                return Ok(Some(if rev { (n - 1 - i) as i64 } else { i as i64 }));
            }
        }
        Ok(None)
    }

    /// ZPOPMIN(rev=false)/ZPOPMAX(rev=true): 弹出 count 个最小/最大 (member, score).
    pub async fn zset_pop(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        rev: bool,
        count: usize,
    ) -> Result<Vec<(Vec<u8>, f64)>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_ZSET).await?;
        let mut all = self.zset_ordered(db, table, key).await?;
        if rev {
            all.reverse();
        }
        let take: Vec<(Vec<u8>, f64)> = all.into_iter().take(count).collect();
        if !take.is_empty() {
            let members: Vec<Vec<u8>> = take.iter().map(|(m, _)| m.clone()).collect();
            self.zset_rem(db, table, key, &members).await?;
        }
        Ok(take)
    }

    /// ZMSCORE: 逐 member 点查 score (缺失 = None), 保持输入序.
    pub async fn zset_mscore(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        members: &[Vec<u8>],
    ) -> Result<Vec<Option<f64>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_ZSET).await?;
        let mut out = Vec::with_capacity(members.len());
        for m in members {
            out.push(self.zset_score_of(db, table, key, m).await?);
        }
        Ok(out)
    }
}
