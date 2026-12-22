use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

impl StorageEngine {
    /// LREM count value: 删除匹配行. count>0 从头数 N; <0 从尾; =0 全部.
    /// value 为 stored 布局 ([tag][payload]).
    pub async fn list_rem(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        count: i64,
        value: &[u8],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        if self.list_meta(db, table, key).await?.is_none() {
            return Ok(0);
        }
        let rows = self.list_rows(db, table, key).await?;
        // 匹配行的物理 idx (扫描序)
        let mut matched: Vec<i64> = Vec::new();
        for (idx, stored) in &rows {
            if self.stored_eq(stored, value).await? {
                matched.push(*idx);
            }
        }
        let victims: Vec<i64> = if count > 0 {
            matched.into_iter().take(count as usize).collect()
        } else if count < 0 {
            let n = count.unsigned_abs() as usize;
            let skip = matched.len().saturating_sub(n);
            matched.into_iter().skip(skip).collect()
        } else {
            matched
        };
        for idx in &victims {
            self.delete_physical(
                db,
                table,
                &ks::encode_data(ks::KIND_LIST, key, &ks::encode_idx(*idx)),
            )
            .await?;
        }
        if !victims.is_empty() {
            self.refresh_list_meta(db, table, key).await?;
        }
        Ok(victims.len() as i64)
    }

    /// LTRIM start stop (含负索引, 保留 [start, stop]).
    pub async fn list_trim(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Result<(), RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        if self.list_meta(db, table, key).await?.is_none() {
            return Ok(());
        }
        let rows = self.list_rows(db, table, key).await?;
        let len = rows.len() as i64;
        let mut s = if start < 0 { len + start } else { start };
        let mut e = if stop < 0 { len + stop } else { stop };
        if s < 0 {
            s = 0;
        }
        if e >= len {
            e = len - 1;
        }
        for (pos, (idx, _)) in rows.iter().enumerate() {
            let pos = pos as i64;
            if s > e || pos < s || pos > e {
                self.delete_physical(
                    db,
                    table,
                    &ks::encode_data(ks::KIND_LIST, key, &ks::encode_idx(*idx)),
                )
                .await?;
            }
        }
        self.refresh_list_meta(db, table, key).await?;
        Ok(())
    }

    /// LPOS value rank count: 返回匹配位置 (0-based, 扫描序).
    /// rank>0 从第 rank 个匹配起; rank<0 从尾倒数. count=0 → 全部.
    pub async fn list_pos(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        value: &[u8],
        rank: i64,
        count: usize,
    ) -> Result<Vec<i64>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        if self.list_meta(db, table, key).await?.is_none() {
            return Ok(vec![]);
        }
        let rows = self.list_rows(db, table, key).await?;
        let mut matches: Vec<i64> = Vec::new();
        for (pos, (_, stored)) in rows.iter().enumerate() {
            if self.stored_eq(stored, value).await? {
                matches.push(pos as i64);
            }
        }
        if rank < 0 {
            matches.reverse();
        }
        let skip = rank.unsigned_abs().saturating_sub(1) as usize;
        let iter = matches.into_iter().skip(skip);
        Ok(if count == 0 {
            iter.collect()
        } else {
            iter.take(count).collect()
        })
    }

    /// LINSERT BEFORE|AFTER pivot value. 返回新长度; pivot 不存在 -1; key 不存在 0.
    /// 优先复用相邻 idx 间的空洞; 无稺密时才整体移位较小一侧 (O(n) 搬行).
    pub async fn list_insert(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        before: bool,
        pivot: &[u8],
        value: &[u8],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        if self.list_meta(db, table, key).await?.is_none() {
            return Ok(0);
        }
        let rows = self.list_rows(db, table, key).await?;
        let mut pivot_pos: Option<usize> = None;
        for (pos, (_, stored)) in rows.iter().enumerate() {
            if self.stored_eq(stored, pivot).await? {
                pivot_pos = Some(pos);
                break;
            }
        }
        let Some(p) = pivot_pos else {
            return Ok(-1);
        };
        let ins = if before { p } else { p + 1 }; // 新元素在扫描序中的位置
        let n = rows.len();
        let new_idx: i64 = if ins == 0 {
            rows[0].0 - 1 // 头前插入 (同 LPUSH)
        } else if ins == n {
            rows[n - 1].0 + 1 // 尾后插入 (同 RPUSH)
        } else if rows[ins].0 - rows[ins - 1].0 > 1 {
            rows[ins - 1].0 + 1 // 复用空洞, O(1)
        } else if ins <= n - ins {
            // 左侧更小: [0..ins) 全部下移 1 (升序处理避免碰撞), 腾出 rows[ins-1].0
            for (idx, _) in rows[..ins].iter() {
                self.move_list_row(db, table, key, *idx, idx - 1).await?;
            }
            rows[ins - 1].0
        } else {
            // 右侧更小: [ins..) 全部上移 1 (降序处理), 腾出 rows[ins].0
            for (idx, _) in rows[ins..].iter().rev() {
                self.move_list_row(db, table, key, *idx, idx + 1).await?;
            }
            rows[ins].0
        };
        self.put_physical(
            db,
            table,
            &ks::encode_data(ks::KIND_LIST, key, &ks::encode_idx(new_idx)),
            value,
        )
        .await?;
        self.refresh_list_meta(db, table, key).await?;
        Ok((n + 1) as i64)
    }
}
