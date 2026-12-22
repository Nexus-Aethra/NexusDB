use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

use super::meta::{dec_meta_count, enc_meta_val};

impl StorageEngine {
    /// GET 的类型感知版: String 命中路径零开销; miss 时探统一类型 meta
    /// `[#]key` (1 次) → 存在即 WRONGTYPE (覆盖全部 Hash/Set/List/ZSet).
    ///
    /// ⭐ U2: 统一 meta 后, 单次探测即能覆盖全类型 (不再限 hash),
    /// 与之前"只探 hash"同成本但语义完整; GET miss 仍只 1 次额外点查.
    pub async fn table_get_typed(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        let got = self.table_get(db, table, key).await?;
        if got.is_some() {
            return Ok(got);
        }
        // ⭐ PERF (F49): 表内从未写过复合类型 → 不可能 WRONGTYPE, 跳过探测
        // (纯 String 表的 GET miss 恢复零额外点查)
        if self.has_composite(db, table)
            && self
                .get_physical(db, table, &ks::encode_type_meta(key))
                .await?
                .is_some()
        {
            return Err(RegistryError::WrongType);
        }
        Ok(None)
    }

    /// DEL 的类型感知版: 删 String 行 + 逐类型探测 meta → 范围删全部子行
    /// (含 SET 覆盖产生的孤儿行; ZSet 额外清 score 索引行).
    /// 返回 key 是否存在过 (任一类型).
    pub async fn key_delete_any(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<bool, RegistryError> {
        let s_existed = self.table_delete(db, table, key).await?;
        // 统一类型 meta: 1 次探测即知 kind, 命中则 purge 整个复合结构
        // ⭐ F49: 纯 String 表跳过探测 (零额外点查)
        let kind = if self.has_composite(db, table) {
            self.get_physical(db, table, &ks::encode_type_meta(key))
                .await?
                .and_then(|v| v.first().copied())
        } else {
            None
        };
        if let Some(kind) = kind {
            self.purge_key_data(db, table, key, kind).await?;
            return Ok(true);
        }
        Ok(s_existed)
    }

    /// ⭐ U2: 清除 key 的整个复合结构 (全部 data 行 + ZSet score 索引 + 类型 meta).
    /// 用于 DEL 与 SET 覆盖异类旧值. kind 由 caller 从 meta value 首字节得出.
    pub(crate) async fn purge_key_data(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        kind: u8,
    ) -> Result<(), RegistryError> {
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let mut prefixes = vec![ks::data_prefix(kind, key)];
        if kind == ks::KIND_ZSET {
            prefixes.push(ks::zscore_prefix(key)); // score 索引行
        }
        let mut pkeys: Vec<Vec<u8>> = Vec::new();
        for prefix in &prefixes {
            self.table_scan_prefix_engine(db, table, root, prefix, &mut |k, _v| {
                pkeys.push(k.to_vec());
                ControlFlow::Continue(())
            })
            .await?;
        }
        for pk in &pkeys {
            self.delete_physical(db, table, pk).await?;
        }
        self.delete_physical(db, table, &ks::encode_type_meta(key))
            .await?;
        Ok(())
    }

    /// ⭐ U2: SET (或其它 String 写入) 前调用 — 若 key 当前是复合类型则
    /// 先 purge (Redis: SET 使 key 变 string, 旧类型丢弃). 非复合时 1 次探测即返.
    pub(crate) async fn purge_composite_if_any(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<(), RegistryError> {
        if let Some(kind) = self
            .get_physical(db, table, &ks::encode_type_meta(key))
            .await?
            .and_then(|v| v.first().copied())
        {
            self.purge_key_data(db, table, key, kind).await?;
        }
        Ok(())
    }

    // =================================================================
    // ⭐ Phase Set: Set ops (member 行空载荷, 存在即成员)
    // =================================================================

    // =================================================================
    // ⭐ U3: recover 计数重建 (修复 crash 中 data 行已落盘但 meta count 未落盘)
    // =================================================================

    /// 遍历全部 db/table 的统一类型 meta 行 `[#]key`, 按实际 data 行数修正
    /// count (List 额外从首尾行重建 head/tail); 数据行已全死则删 meta.
    /// 开库时调一次, 成本与复合 key 总行数同量级.
    pub(crate) async fn rebuild_composite_counts(&mut self) -> Result<(), RegistryError> {
        let dbs = self.list_dbs();
        for db in dbs {
            let tables = self.list_tables(&db)?;
            for table in tables {
                let Some(entry) = self.table_entry(&db, &table).await? else {
                    continue;
                };
                // Vector tables have their own root page format and no segment
                // composite rows; never scan them with the B+Tree walker.
                if !matches!(
                    entry.table_format(),
                    Some(crate::table_directory::TableFormat::SegmentV2)
                ) {
                    continue;
                }
                let root = entry.root_vpid;
                // ⭐ Y1: 顺路重建 SQL 表的索引 bloom — 探 [$] schema 行,
                // 有则扫全部 [I] 索引行喂 bloom (重启后剪枝照样生效, 无假阴性)
                if self
                    .get_physical(&db, &table, &ks::encode_schema_row())
                    .await?
                    .is_some()
                {
                    let mut entries: Vec<(u32, Vec<u8>)> = Vec::new();
                    self.table_scan_prefix_engine(
                        db.as_str(),
                        table.as_str(),
                        root,
                        &[ks::KIND_INDEX],
                        &mut |k, _v| {
                            if k.len() >= 5
                                && let Some(iid_raw) = k.get(1..5)
                                && let Some((ev, _)) = ks::split_index_val(&k[5..])
                            {
                                let iid = u32::from_be_bytes(iid_raw.try_into().expect("4B"));
                                entries.push((iid, ev.to_vec()));
                            }
                            ControlFlow::Continue(())
                        },
                    )
                    .await?;
                    for (iid, ev) in entries {
                        self.bloom_entry(&db, &table, iid).insert(&ev);
                    }
                }
                // 1. 收集本表全部类型 meta 物理 key
                let mut metas: Vec<Vec<u8>> = Vec::new();
                self.table_scan_prefix_engine(
                    db.as_str(),
                    table.as_str(),
                    root,
                    &ks::type_meta_scan_prefix(),
                    &mut |k, _v| {
                        metas.push(k.to_vec());
                        ControlFlow::Continue(())
                    },
                )
                .await?;
                // 2. 逐个重算
                if !metas.is_empty() {
                    // ⭐ F49: 开库重建复合类型提示位 (热路径探测跳过的依据)
                    self.mark_composite(&db, &table);
                }
                for mk in metas {
                    let Some(ukey) = ks::split_type_meta(&mk).map(|k| k.to_vec()) else {
                        continue;
                    };
                    let Some(v) = self.get_physical(&db, &table, &mk).await? else {
                        continue;
                    };
                    let Some(&kind) = v.first() else { continue };

                    if kind == ks::KIND_LIST {
                        let (mut cnt, mut mn, mut mx) = (0u64, i64::MAX, i64::MIN);
                        let prefix = ks::data_prefix(ks::KIND_LIST, &ukey);
                        self.table_scan_prefix_engine(
                            db.as_str(),
                            table.as_str(),
                            root,
                            &prefix,
                            &mut |k, _v| {
                                if let Some((_, suf)) = ks::split_data(k)
                                    && suf.len() == 8
                                {
                                    let idx = ks::decode_idx(suf.try_into().expect("8B"));
                                    cnt += 1;
                                    mn = mn.min(idx);
                                    mx = mx.max(idx);
                                }
                                ControlFlow::Continue(())
                            },
                        )
                        .await?;
                        if cnt == 0 {
                            self.delete_physical(&db, &table, &mk).await?;
                        } else {
                            self.put_list_meta(&db, &table, &ukey, cnt, mn, mx).await?;
                        }
                    } else {
                        // Hash/Set/ZSet: count = data 行数 (ZSet 只算 member→score 行)
                        let mut cnt = 0u64;
                        let prefix = ks::data_prefix(kind, &ukey);
                        self.table_scan_prefix_engine(
                            db.as_str(),
                            table.as_str(),
                            root,
                            &prefix,
                            &mut |_k, _v| {
                                cnt += 1;
                                ControlFlow::Continue(())
                            },
                        )
                        .await?;
                        if cnt == 0 {
                            self.delete_physical(&db, &table, &mk).await?;
                        } else if dec_meta_count(&v) != cnt {
                            self.put_physical(&db, &table, &mk, &enc_meta_val(kind, cnt))
                                .await?;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
