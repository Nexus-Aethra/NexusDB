use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

impl StorageEngine {
    /// 只读预览 LPOP/RPOP 即将弹出的值, 不修改列表.
    ///
    /// 与 `list_pop` 使用相同的空洞收缩逻辑, 但只读取边界元素, 复杂度 O(count),
    /// 避免调用方用 `list_range(0, len-1)` 做 RPOP 预检时退化为全表扫描.
    pub async fn list_peek_pop(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        left: bool,
        count: usize,
    ) -> Result<Vec<Vec<u8>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        let Some((mut cnt, mut head, mut tail)) = self.list_meta(db, table, key).await? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        'peek: for _ in 0..count {
            if cnt == 0 {
                break;
            }
            loop {
                if head > tail {
                    break 'peek;
                }
                let idx = if left { head } else { tail };
                let ek = ks::encode_data(ks::KIND_LIST, key, &ks::encode_idx(idx));
                if let Some(v) = self.get_physical(db, table, &ek).await? {
                    out.push(v);
                    cnt -= 1;
                    if left {
                        head += 1;
                    } else {
                        tail -= 1;
                    }
                    break;
                }
                if left {
                    head += 1;
                } else {
                    tail -= 1;
                }
            }
        }
        Ok(out)
    }

    /// LLEN.
    pub async fn list_len(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        Ok(self
            .list_meta(db, table, key)
            .await?
            .map(|(c, _, _)| c)
            .unwrap_or(0) as i64)
    }

    /// LRANGE start end (含负索引, end inclusive). 返回 stored 值 (caller 渲染).
    pub async fn list_range(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        start: i64,
        end: i64,
    ) -> Result<Vec<Vec<u8>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        let Some((cnt, _, _)) = self.list_meta(db, table, key).await? else {
            return Ok(vec![]);
        };
        let len = cnt as i64;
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
        // 扫描全部元素 (BTree 序 = 列表左到右), 取 [s..=e]
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let prefix = ks::data_prefix(ks::KIND_LIST, key);
        let mut pos = 0i64;
        let mut out = Vec::new();
        self.table_scan_prefix_engine(db, table, root, &prefix, &mut |_k, v| {
            if pos >= s && pos <= e {
                out.push(v.to_vec());
            }
            pos += 1;
            if pos > e {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .await?;
        Ok(out)
    }

    /// LINDEX idx (含负索引). 返回 stored 值.
    ///
    /// ⭐ C2: 按扫描序取第 pos 个 (O(n), 符合 Redis) — 不再假设 idx 连续
    /// (LREM/LTRIM/LINSERT 会留空洞).
    pub async fn list_index(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        idx: i64,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        let Some((cnt, _, _)) = self.list_meta(db, table, key).await? else {
            return Ok(None);
        };
        let len = cnt as i64;
        let pos = if idx < 0 { len + idx } else { idx };
        if pos < 0 || pos >= len {
            return Ok(None);
        }
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let prefix = ks::data_prefix(ks::KIND_LIST, key);
        let mut i = 0i64;
        let mut found: Option<Vec<u8>> = None;
        self.table_scan_prefix_engine(db, table, root, &prefix, &mut |_k, v| {
            if i == pos {
                found = Some(v.to_vec());
                return ControlFlow::Break(());
            }
            i += 1;
            ControlFlow::Continue(())
        })
        .await?;
        // 扫描拿到的是裸 stored, 溢出描述符需展开
        if let Some(v) = &mut found
            && crate::overflow::is_indirect(v)
        {
            *v = crate::overflow::read_overflow(self.pager_mut(), v).await?;
        }
        Ok(found)
    }
}
