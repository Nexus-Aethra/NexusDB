use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

impl StorageEngine {
    /// LPUSH(left=true)/RPUSH: 逐个 push, 返回新长度.
    /// LPUSH 多值逆序落地 (Redis: LPUSH k a b c → c b a).
    pub async fn list_push(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        values: &[Vec<u8>],
        left: bool,
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        let (mut count, mut head, mut tail) =
            self.list_meta(db, table, key).await?.unwrap_or((0, 0, 0));
        for v in values {
            let idx = if count == 0 {
                0
            } else if left {
                head - 1
            } else {
                tail + 1
            };
            let ek = ks::encode_data(ks::KIND_LIST, key, &ks::encode_idx(idx));
            self.put_physical(db, table, &ek, v).await?;
            if count == 0 {
                head = idx;
                tail = idx;
            } else if left {
                head = idx;
            } else {
                tail = idx;
            }
            count += 1;
        }
        self.put_list_meta(db, table, key, count, head, tail)
            .await?;
        Ok(count as i64)
    }

    /// LPOP(left=true)/RPOP: 弹出 count 个, 返回 stored 值 (caller 渲染).
    ///
    /// ⭐ C2: 容忍中段空洞 (LREM/LTRIM 产生) — extreme idx 上 get miss 时
    /// 朝内收缩一格重试 (步数上限 = 历史删除数, 摊还可接受).
    pub async fn list_pop(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        left: bool,
        count: usize,
    ) -> Result<Vec<Vec<u8>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        let Some((mut cnt, mut head, mut tail)) = self.list_meta(db, table, key).await? else {
            return Ok(vec![]);
        };
        let mut out = Vec::new();
        'pop: for _ in 0..count {
            if cnt == 0 {
                break;
            }
            loop {
                if head > tail {
                    cnt = 0;
                    break 'pop;
                }
                let idx = if left { head } else { tail };
                let ek = ks::encode_data(ks::KIND_LIST, key, &ks::encode_idx(idx));
                if let Some(v) = self.get_physical(db, table, &ek).await? {
                    out.push(v);
                    self.delete_physical(db, table, &ek).await?;
                    cnt -= 1;
                    if left {
                        head += 1;
                    } else {
                        tail -= 1;
                    }
                    break;
                }
                // 空洞: 收缩一格再试 (不减 cnt)
                if left {
                    head += 1;
                } else {
                    tail -= 1;
                }
            }
        }
        if cnt == 0 {
            self.delete_physical(db, table, &ks::encode_type_meta(key))
                .await?;
        } else {
            self.put_list_meta(db, table, key, cnt, head, tail).await?;
        }
        Ok(out)
    }

    /// LSET idx val (含负索引). 返回 false = 越界.
    ///
    /// ⭐ C2: 扫描定位第 pos 个行的物理 idx 后原位覆写 (旧溢出链自动释放).
    pub async fn list_set(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        idx: i64,
        value: &[u8],
    ) -> Result<bool, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_LIST).await?;
        let Some((cnt, _, _)) = self.list_meta(db, table, key).await? else {
            return Ok(false);
        };
        let len = cnt as i64;
        let pos = if idx < 0 { len + idx } else { idx };
        if pos < 0 || pos >= len {
            return Ok(false);
        }
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let prefix = ks::data_prefix(ks::KIND_LIST, key);
        let mut i = 0i64;
        let mut target: Option<i64> = None;
        self.table_scan_prefix_engine(db, table, root, &prefix, &mut |k, _v| {
            if i == pos {
                if let Some((_, suf)) = ks::split_data(k)
                    && suf.len() == 8
                {
                    target = Some(ks::decode_idx(suf.try_into().expect("8B")));
                }
                return ControlFlow::Break(());
            }
            i += 1;
            ControlFlow::Continue(())
        })
        .await?;
        let Some(actual) = target else {
            return Ok(false);
        };
        self.put_physical(
            db,
            table,
            &ks::encode_data(ks::KIND_LIST, key, &ks::encode_idx(actual)),
            value,
        )
        .await?;
        Ok(true)
    }
}
