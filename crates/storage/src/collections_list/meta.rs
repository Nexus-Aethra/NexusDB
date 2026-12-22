use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

impl StorageEngine {
    pub(super) async fn list_meta(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<(u64, i64, i64)>, RegistryError> {
        Ok(self
            .get_physical(db, table, &ks::encode_type_meta(key))
            .await?
            .map(|v| {
                if v.len() < 25 {
                    (0, 0, 0)
                } else {
                    (
                        u64::from_le_bytes(v[1..9].try_into().expect("8B")),
                        i64::from_le_bytes(v[9..17].try_into().expect("8B")),
                        i64::from_le_bytes(v[17..25].try_into().expect("8B")),
                    )
                }
            }))
    }

    pub(crate) async fn put_list_meta(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        count: u64,
        head: i64,
        tail: i64,
    ) -> Result<(), RegistryError> {
        self.mark_composite(db, table); // ⭐ F49 (List 全部写路径的单点)
        let mut v = Vec::with_capacity(25);
        v.push(ks::KIND_LIST);
        v.extend_from_slice(&count.to_le_bytes());
        v.extend_from_slice(&head.to_le_bytes());
        v.extend_from_slice(&tail.to_le_bytes());
        self.put_physical(db, table, &ks::encode_type_meta(key), &v)
            .await
            .map(|_| ())
    }

    /// 扫描全部 (物理 idx, 裸 stored) 行, 扫描序 = 列表左到右.
    pub(super) async fn list_rows(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Vec<(i64, Vec<u8>)>, RegistryError> {
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let prefix = ks::data_prefix(ks::KIND_LIST, key);
        let mut rows: Vec<(i64, Vec<u8>)> = Vec::new();
        self.table_scan_prefix_engine(db, table, root, &prefix, &mut |k, v| {
            if let Some((_, suf)) = ks::split_data(k)
                && suf.len() == 8
            {
                rows.push((ks::decode_idx(suf.try_into().expect("8B")), v.to_vec()));
            }
            ControlFlow::Continue(())
        })
        .await?;
        Ok(rows)
    }

    /// stored 与目标值比较 (溢出描述符先展开).
    pub(super) async fn stored_eq(
        &mut self,
        stored: &[u8],
        want: &[u8],
    ) -> Result<bool, RegistryError> {
        if crate::overflow::is_indirect(stored) {
            let full = crate::overflow::read_overflow(self.pager_mut(), stored).await?;
            Ok(full == want)
        } else {
            Ok(stored == want)
        }
    }

    /// 搜行后更新 meta: 从剩余行重算 count/head/tail (全删 → 删 meta).
    pub(super) async fn refresh_list_meta(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<(), RegistryError> {
        let rows = self.list_rows(db, table, key).await?;
        if rows.is_empty() {
            self.delete_physical(db, table, &ks::encode_type_meta(key))
                .await?;
        } else {
            let head = rows.first().expect("non-empty").0;
            let tail = rows.last().expect("non-empty").0;
            self.put_list_meta(db, table, key, rows.len() as u64, head, tail)
                .await?;
        }
        Ok(())
    }

    /// 搬行: 读完整 value (溢出展开) → 写新 idx → 删旧 idx (释放旧溢出链).
    pub(super) async fn move_list_row(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        from: i64,
        to: i64,
    ) -> Result<(), RegistryError> {
        let from_k = ks::encode_data(ks::KIND_LIST, key, &ks::encode_idx(from));
        let Some(full) = self.get_physical(db, table, &from_k).await? else {
            return Ok(()); // 空洞容忍
        };
        self.put_physical(
            db,
            table,
            &ks::encode_data(ks::KIND_LIST, key, &ks::encode_idx(to)),
            &full,
        )
        .await?;
        self.delete_physical(db, table, &from_k).await?;
        Ok(())
    }
}
