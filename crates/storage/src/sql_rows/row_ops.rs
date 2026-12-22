use crate::engine::StorageEngine;
use crate::registry::RegistryError;
use crate::row::{self, ColValue};
use crate::schema::ColType;

use super::types::{RowIncrDelta, se};

impl StorageEngine {
    /// ⭐ S1: 部分列更新 — shard 端读-改-写 (引擎单线程天然原子).
    /// 不存在 → Ok(false) 不更新; 复用 row_put (UNIQUE 校验/索引跟随全继承).
    /// sets 列号越界/改 pk 由 worker 规划层拦截, 此处防御性校验.
    pub async fn row_update(
        &mut self,
        db: &str,
        table: &str,
        pk: &[u8],
        sets: &[(u16, row::SetVal)],
    ) -> Result<bool, RegistryError> {
        let schema = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| se(format!("table {db}.{table} has no schema")))?;
        let Some(old) = self.row_get(db, table, pk).await? else {
            return Ok(false);
        };
        let mut values = row::decode_row(&schema, &old).map_err(se)?;
        for (col, sv) in sets {
            let i = *col as usize;
            if i >= values.len() || i == schema.pk_col as usize {
                return Err(se(format!("bad update column {col}")));
            }
            // ⭐ PG 兼容: 表达式对旧行求值 (行内引用用已更新列的前序 set 结果 —
            // PG 语义: 同一 SET 列表按书写序, 后续引用可见前序更新).
            values[i] = match sv {
                row::SetVal::Val(v) => v.clone(),
                row::SetVal::Expr(e) => row::eval_row_expr(e, &values),
            };
        }
        self.row_put(db, table, pk, &values).await?;
        Ok(true)
    }

    /// RESP SQL adapter 的字段删除: 在单 shard 引擎内把指定可空列置为 NULL，
    /// 并返回实际由非 NULL 变为 NULL 的列数。row_put 负责同步维护二级索引，
    /// 因而 NULL 列对应的索引项也会被移除。
    pub async fn row_unset(
        &mut self,
        db: &str,
        table: &str,
        pk: &[u8],
        cols: &[u16],
    ) -> Result<i64, RegistryError> {
        let schema = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| se(format!("table {db}.{table} has no schema")))?;
        let Some(old) = self.row_get(db, table, pk).await? else {
            return Ok(0);
        };
        let mut values = row::decode_row(&schema, &old).map_err(se)?;
        let mut changed = 0i64;
        for col in cols {
            let i = *col as usize;
            if i >= values.len() || i == schema.pk_col as usize || !schema.columns[i].nullable {
                return Err(se(format!("bad nullable unset column {col}")));
            }
            if !matches!(values[i], row::ColValue::Null) {
                values[i] = row::ColValue::Null;
                changed += 1;
            }
        }
        if changed != 0 {
            self.row_put(db, table, pk, &values).await?;
        }
        Ok(changed)
    }

    /// 条件字段写：仅当目标列当前为 NULL 时才写入，返回是否写入。
    /// 行不存在不是可安全构造的部分 SQL row，明确报错而非退化为 worker 读后创建。
    pub async fn row_set_nx(
        &mut self,
        db: &str,
        table: &str,
        pk: &[u8],
        col: u16,
        val: row::ColValue,
    ) -> Result<bool, RegistryError> {
        let schema = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| se(format!("table {db}.{table} has no schema")))?;
        let Some(old) = self.row_get(db, table, pk).await? else {
            return Err(se(
                "SQL row does not exist; HSETNX adapter does not create partial rows",
            ));
        };
        let i = col as usize;
        if i >= schema.columns.len() || i == schema.pk_col as usize {
            return Err(se(format!("bad conditional update column {col}")));
        }
        let mut values = row::decode_row(&schema, &old).map_err(se)?;
        if !matches!(values[i], row::ColValue::Null) {
            return Ok(false);
        }
        values[i] = val;
        self.row_put(db, table, pk, &values).await?;
        Ok(true)
    }

    /// RESP SQL adapter 的原子 patch/upsert：行存在时只更新 sets；行不存在时写入
    /// 已由 worker 按 schema/default 构造好的完整 insert_values。返回 HSET 语义的
    /// 新增可见字段数，整个“是否存在→写入”决策在 shard 内完成。
    pub async fn row_patch_upsert(
        &mut self,
        db: &str,
        table: &str,
        pk: &[u8],
        sets: &[(u16, row::SetVal)],
        insert_values: &[row::ColValue],
    ) -> Result<i64, RegistryError> {
        let schema = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| se(format!("table {db}.{table} has no schema")))?;
        let Some(old) = self.row_get(db, table, pk).await? else {
            self.row_put(db, table, pk, insert_values).await?;
            return Ok(sets.len() as i64);
        };
        let mut values = row::decode_row(&schema, &old).map_err(se)?;
        let mut added = 0i64;
        for (col, sv) in sets {
            let i = *col as usize;
            if i >= values.len() || i == schema.pk_col as usize {
                return Err(se(format!("bad update column {col}")));
            }
            let next = match sv {
                row::SetVal::Val(v) => v.clone(),
                row::SetVal::Expr(e) => row::eval_row_expr(e, &values),
            };
            if matches!(values[i], row::ColValue::Null) && !matches!(next, row::ColValue::Null) {
                added += 1;
            }
            values[i] = next;
        }
        self.row_put(db, table, pk, &values).await?;
        Ok(added)
    }

    /// 单列数值原子自增并返回新值。调用方已按 schema 校验列号；这里仍在
    /// shard/engine 单线程内完成 read-modify-write，不能拆成上层 RowGet+RowUpdate。
    pub async fn row_incr(
        &mut self,
        db: &str,
        table: &str,
        pk: &[u8],
        col: u16,
        delta: RowIncrDelta,
    ) -> Result<ColValue, RegistryError> {
        let schema = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| se(format!("table {db}.{table} has no schema")))?;
        let Some(old) = self.row_get(db, table, pk).await? else {
            return Err(se("SQL row does not exist"));
        };
        let mut values = row::decode_row(&schema, &old).map_err(se)?;
        let i = col as usize;
        if i >= values.len() || i == schema.pk_col as usize {
            return Err(se(format!("bad increment column {col}")));
        }
        let next = match (schema.columns[i].ty, &values[i], delta) {
            (ColType::I64, ColValue::I64(v), RowIncrDelta::Int(d)) => ColValue::I64(
                v.checked_add(d)
                    .ok_or_else(|| se("integer increment overflow"))?,
            ),
            (ColType::F64, ColValue::F64(v), RowIncrDelta::Float(d)) => {
                let n = *v + d;
                if n.is_finite() {
                    ColValue::F64(n)
                } else {
                    return Err(se("float increment overflow"));
                }
            }
            (ColType::F64, ColValue::F64(v), RowIncrDelta::Int(d)) => {
                let n = *v + d as f64;
                if n.is_finite() {
                    ColValue::F64(n)
                } else {
                    return Err(se("float increment overflow"));
                }
            }
            (ColType::I64, _, RowIncrDelta::Float(_)) => {
                return Err(se("HINCRBYFLOAT requires a double column"));
            }
            (_, ColValue::Null, _) => return Err(se("cannot increment NULL SQL column")),
            _ => return Err(se("increment requires a numeric SQL column")),
        };
        values[i] = next.clone();
        self.row_put(db, table, pk, &values).await?;
        Ok(next)
    }

    /// ⭐ S1: SQL DROP TABLE — 物理删表 + 清 engine 侧派生状态
    /// (schema 镜像 / index bloom / 复合提示位). 返回表是否存在过.
    pub async fn drop_table_sql(&mut self, db: &str, table: &str) -> Result<bool, RegistryError> {
        let existed = self.drop_table(db, table).await?;
        self.purge_table_state(db, table);
        Ok(existed)
    }
}
