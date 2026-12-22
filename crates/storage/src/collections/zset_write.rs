use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

use super::meta::{dec_meta_count, enc_meta_val};

impl StorageEngine {
    // ⭐ Phase Z: ZSet 双索引
    //   meta       [Z][0][klen][key] = [kind][count u64]
    //   member→score [Z][1][klen][key][member] = score(f64 LE 8B)  (点查)
    //   score→member [Z][2][klen][key][score8 保序][member] = [1]   (有序扫)
    // =================================================================

    async fn zset_count(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<u64>, RegistryError> {
        Ok(self
            .get_physical(db, table, &ks::encode_type_meta(key))
            .await?
            .map(|v| dec_meta_count(&v)))
    }

    /// 读 member 的 score (点查 index1).
    pub(super) async fn zset_score_of(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        member: &[u8],
    ) -> Result<Option<f64>, RegistryError> {
        Ok(self
            .get_physical(db, table, &ks::encode_data(ks::KIND_ZSET, key, member))
            .await?
            .and_then(|v| {
                v.get(..8)
                    .map(|b| f64::from_le_bytes(b.try_into().expect("8B")))
            }))
    }

    /// ZADD: 返回**新增**成员数 (已存在只更新 score). 双索引一致维护.
    pub async fn zset_add(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        pairs: &[(f64, Vec<u8>)],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_ZSET).await?;
        self.mark_composite(db, table); // ⭐ F49
        let mut count = self.zset_count(db, table, key).await?.unwrap_or(0);
        // ⭐ O2: 旧 score 批量读 (index1) + 写入批量化; 删旧 index2 仍逐条
        // (delete 无批量基建, 记录). 批内同 member 重复: 后写覆盖, 逐项处理
        // 时用本地 last_score 跟踪保证 index2 一致.
        let idx1s: Vec<Vec<u8>> = pairs
            .iter()
            .map(|(_, m)| ks::encode_data(ks::KIND_ZSET, key, m))
            .collect();
        let refs: Vec<&[u8]> = idx1s.iter().map(|k| k.as_slice()).collect();
        let olds = self.get_physical_many(db, table, &refs).await?;
        let dec_score = |v: &[u8]| -> Option<f64> { v.try_into().ok().map(f64::from_le_bytes) };
        // member → 本批内最新已处理 score (覆盖旧盘上值)
        let mut last: std::collections::HashMap<&[u8], f64> = std::collections::HashMap::new();
        let mut score_bytes: Vec<[u8; 8]> = Vec::with_capacity(pairs.len());
        let mut writes: Vec<(Vec<u8>, &[u8])> = Vec::new();
        let mut added = 0u64;
        // 先算删除集与新增数 (删除必须先于批量写提交, 防同批新旧行乱序)
        for (i, (score, member)) in pairs.iter().enumerate() {
            let prev = last
                .get(member.as_slice())
                .copied()
                .or_else(|| olds[i].as_deref().and_then(dec_score));
            match prev {
                Some(old) if old == *score => {
                    last.insert(member.as_slice(), *score);
                    score_bytes.push(score.to_le_bytes());
                    continue;
                }
                Some(old) => {
                    self.delete_physical(
                        db,
                        table,
                        &ks::encode_zscore(key, ks::encode_f64_ordered(old), member),
                    )
                    .await?;
                }
                None => added += 1,
            }
            last.insert(member.as_slice(), *score);
            score_bytes.push(score.to_le_bytes());
        }
        // 批量写: index1 (member→score LE) + index2 (score→member 占位)
        for (i, (score, member)) in pairs.iter().enumerate() {
            // 批内重复 member: 只写最终 score 的行 (last 判定)
            if last.get(member.as_slice()) != Some(score) {
                continue;
            }
            writes.push((idx1s[i].clone(), &score_bytes[i]));
            writes.push((
                ks::encode_zscore(key, ks::encode_f64_ordered(*score), member),
                &[1u8],
            ));
        }
        let meta_val;
        if added > 0 {
            count += added;
            meta_val = enc_meta_val(ks::KIND_ZSET, count);
            writes.push((ks::encode_type_meta(key), &meta_val));
        }
        self.put_physical_many(db, table, &writes).await?;
        Ok(added as i64)
    }

    /// ZSCORE.
    pub async fn zset_score(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        member: &[u8],
    ) -> Result<Option<f64>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_ZSET).await?;
        self.zset_score_of(db, table, key, member).await
    }

    /// ZINCRBY: 新 score = 旧 (或 0) + delta.
    pub async fn zset_incr(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        delta: f64,
        member: &[u8],
    ) -> Result<f64, RegistryError> {
        let cur = self
            .zset_score(db, table, key, member)
            .await?
            .unwrap_or(0.0);
        let new = cur + delta;
        self.zset_add(db, table, key, &[(new, member.to_vec())])
            .await?;
        Ok(new)
    }

    /// ZREM: 返回实删数; count 归 0 删 meta.
    pub async fn zset_rem(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        members: &[Vec<u8>],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_ZSET).await?;
        let mut removed = 0u64;
        for member in members {
            if let Some(old) = self.zset_score_of(db, table, key, member).await? {
                self.delete_physical(db, table, &ks::encode_data(ks::KIND_ZSET, key, member))
                    .await?;
                self.delete_physical(
                    db,
                    table,
                    &ks::encode_zscore(key, ks::encode_f64_ordered(old), member),
                )
                .await?;
                removed += 1;
            }
        }
        if removed > 0 {
            let count = self.zset_count(db, table, key).await?.unwrap_or(0);
            let remain = count.saturating_sub(removed);
            let mk = ks::encode_type_meta(key);
            if remain == 0 {
                self.delete_physical(db, table, &mk).await?;
            } else {
                self.put_physical(db, table, &mk, &enc_meta_val(ks::KIND_ZSET, remain))
                    .await?;
            }
        }
        Ok(removed as i64)
    }

    /// ZCARD.
    pub async fn zset_card(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_ZSET).await?;
        Ok(self.zset_count(db, table, key).await?.unwrap_or(0) as i64)
    }
}
