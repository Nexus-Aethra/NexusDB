use super::types::{Column, FkDef, IndexDef, RespRowAdapter, SchemaError, TableSchema};

impl TableSchema {
    /// 新建 schema (校验引用合法性). indexes 的 iid 由本函数重新分配;
    /// `unique_cols` 建唯一索引 (⭐ O3); `global_unique_cols` 建全局唯一索引
    /// (⭐ F65, 隐含 unique); 与 index_cols 并集去重后按序分配 iid.
    pub fn new(
        columns: Vec<Column>,
        pk_col: u16,
        index_cols: &[u16],
        unique_cols: &[u16],
        global_unique_cols: &[u16],
        composite_unique_cols: &[Vec<u16>],
        fks: &[FkDef],
    ) -> Result<Self, SchemaError> {
        if pk_col as usize >= columns.len() {
            return Err(SchemaError::BadRef);
        }
        let mut next_iid = 0u32;
        let mut indexes: Vec<IndexDef> = Vec::with_capacity(
            index_cols.len()
                + unique_cols.len()
                + global_unique_cols.len()
                + composite_unique_cols.len(),
        );
        let mut seen_cols = std::collections::HashSet::new();
        // (列集, unique, global); 单列索引逐列登记, 复合唯一整组登记
        let mut push_index = |indexes: &mut Vec<IndexDef>,
                              cols: Vec<u16>,
                              unique: bool,
                              global: bool|
         -> Result<(), SchemaError> {
            let col = cols[0];
            if col as usize >= columns.len() {
                return Err(SchemaError::BadRef);
            }
            if col == pk_col && global {
                // pk 已天然全局唯一 (存储 key), 无需占坑
                return Err(SchemaError::BadRef);
            }
            if cols.iter().any(|&c| c as usize >= columns.len()) {
                return Err(SchemaError::BadRef);
            }
            // 去重: 单列索引按列判重; 复合整组判重 (与既有单列键不同 → 保留)
            let dup = if cols.len() == 1 {
                seen_cols.contains(&col)
            } else {
                indexes.iter().any(|i| i.cols == cols)
            };
            if dup {
                return Ok(());
            }
            indexes.push(IndexDef {
                iid: next_iid,
                col,
                cols,
                unique,
                global,
            });
            next_iid += 1;
            seen_cols.insert(col);
            Ok(())
        };
        for &col in index_cols {
            push_index(&mut indexes, vec![col], false, false)?;
        }
        for &col in unique_cols {
            push_index(&mut indexes, vec![col], true, false)?;
        }
        for &col in global_unique_cols {
            push_index(&mut indexes, vec![col], true, true)?;
        }
        for group in composite_unique_cols {
            if group.len() < 2 {
                return Err(SchemaError::BadRef);
            }
            push_index(&mut indexes, group.clone(), true, false)?;
        }
        Ok(Self {
            version: 1,
            version_ncols: vec![columns.len() as u16],
            columns,
            pk_col,
            indexes,
            next_iid,
            dropped: Vec::new(),
            fks: fks.to_vec(),
            resp_row_adapter: RespRowAdapter::Disabled,
        })
    }

    /// ⭐ F79 (ALTER): 追加一列产新 schema (version+1, 记录新版本列数).
    /// 仅追加到末尾; pk_col/indexes 不变 (不移位). version 超 255 报错.
    pub fn with_added_column(&self, col: Column) -> Result<Self, SchemaError> {
        let new_ver = self.version.checked_add(1).ok_or(SchemaError::BadFormat)?;
        let mut columns = self.columns.clone();
        columns.push(col);
        let mut version_ncols = self.version_ncols.clone();
        version_ncols.push(columns.len() as u16);
        Ok(Self {
            version: new_ver,
            columns,
            pk_col: self.pk_col,
            indexes: self.indexes.clone(),
            next_iid: self.next_iid,
            version_ncols,
            dropped: self.dropped.clone(),
            fks: self.fks.clone(),
            resp_row_adapter: self.resp_row_adapter,
        })
    }

    /// ⭐ compat (DROP COLUMN): 标记删除一列 — 该列保留在 columns (行布局不变,
    /// 存量行零重写), 从可见列/索引移除; version 不变 (列数未变). 重复删/越界报错.
    pub fn with_dropped_column(&self, col_idx: u16) -> Result<Self, SchemaError> {
        if col_idx as usize >= self.columns.len() || self.dropped.contains(&col_idx) {
            return Err(SchemaError::BadRef);
        }
        let mut dropped = self.dropped.clone();
        dropped.push(col_idx);
        Ok(Self {
            version: self.version,
            version_ncols: self.version_ncols.clone(),
            columns: self.columns.clone(),
            pk_col: self.pk_col,
            indexes: self
                .indexes
                .iter()
                .filter(|i| i.col != col_idx)
                .cloned()
                .collect(),
            next_iid: self.next_iid,
            dropped,
            fks: self.fks.clone(),
            resp_row_adapter: self.resp_row_adapter,
        })
    }

    /// 产出仅改变 RESP 行适配开关的新 schema；不改变行格式或 schema.version。
    pub fn with_resp_row_adapter(&self, enabled: bool) -> Self {
        let mut next = self.clone();
        next.resp_row_adapter = if enabled {
            RespRowAdapter::Enabled
        } else {
            RespRowAdapter::Disabled
        };
        next
    }

    /// ⭐ F79: 某行版本写入时的列数 (行首部 version 字节 → 列数). 未知版本回退当前列数.
    pub fn col_count_at(&self, ver: u8) -> usize {
        if ver >= 1 && (ver as usize) <= self.version_ncols.len() {
            self.version_ncols[ver as usize - 1] as usize
        } else {
            self.columns.len()
        }
    }

    /// 按列名查列下标.
    /// ⭐ compat (DROP COLUMN): 列名 → 列号 (跳过已删列 → None, 显式引用报 unknown).
    pub fn col_by_name(&self, name: &str) -> Option<u16> {
        self.columns
            .iter()
            .position(|c| c.name == name)
            .map(|i| i as u16)
            .filter(|&i| !self.dropped.contains(&i))
    }
}
