use std::sync::Arc;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::row::{self, ColValue, SetVal};
use crate::schema::{ColType, TableSchema};

use super::types::{TxnStage, schema_err};

impl StorageEngine {
    pub(super) async fn stage_row_update(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        sets: &[(u16, SetVal)],
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let Some(old) = self.stage_read(stage, db, table, &rk).await? else {
            return Ok(()); // row_update on missing row is a no-op
        };
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        for (col, sv) in sets {
            let i = *col as usize;
            if i >= values.len() || i == schema.pk_col as usize {
                return Err(schema_err(format!("bad update column {col}")));
            }
            values[i] = match sv {
                SetVal::Val(v) => v.clone(),
                SetVal::Expr(e) => row::eval_row_expr(e, &values),
            };
        }
        self.stage_row_put(stage, db, table, pk, &values, false, false)
            .await
    }

    pub(super) async fn stage_row_unset(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        cols: &[u16],
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let Some(old) = self.stage_read(stage, db, table, &rk).await? else {
            return Ok(());
        };
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        let mut changed = false;
        for col in cols {
            let i = *col as usize;
            if i >= values.len() || i == schema.pk_col as usize || !schema.columns[i].nullable {
                return Err(schema_err(format!("bad nullable unset column {col}")));
            }
            if !matches!(values[i], ColValue::Null) {
                values[i] = ColValue::Null;
                changed = true;
            }
        }
        if changed {
            self.stage_row_put(stage, db, table, pk, &values, false, false)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn stage_row_set_nx(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        col: u16,
        val: &ColValue,
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let old = self
            .stage_read(stage, db, table, &rk)
            .await?
            .ok_or_else(|| {
                schema_err("SQL row does not exist; HSETNX adapter does not create partial rows")
            })?;
        let i = col as usize;
        if i >= schema.columns.len() || i == schema.pk_col as usize {
            return Err(schema_err(format!("bad conditional update column {col}")));
        }
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        if !matches!(values[i], ColValue::Null) {
            return Ok(());
        }
        values[i] = val.clone();
        self.stage_row_put(stage, db, table, pk, &values, false, false)
            .await
    }

    pub(super) async fn stage_row_patch_upsert(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        sets: &[(u16, SetVal)],
        insert_values: &[ColValue],
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let Some(old) = self.stage_read(stage, db, table, &rk).await? else {
            return self
                .stage_row_put(stage, db, table, pk, insert_values, true, false)
                .await;
        };
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        for (col, sv) in sets {
            let i = *col as usize;
            if i >= values.len() || i == schema.pk_col as usize {
                return Err(schema_err(format!("bad update column {col}")));
            }
            values[i] = match sv {
                SetVal::Val(v) => v.clone(),
                SetVal::Expr(e) => row::eval_row_expr(e, &values),
            };
        }
        self.stage_row_put(stage, db, table, pk, &values, false, false)
            .await
    }

    pub(super) async fn stage_row_incr(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        col: u16,
        delta: &crate::sql_rows::RowIncrDelta,
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let old = self
            .stage_read(stage, db, table, &rk)
            .await?
            .ok_or_else(|| schema_err("SQL row does not exist"))?;
        let mut values = row::decode_row(&schema, &old).map_err(schema_err)?;
        let i = col as usize;
        if i >= values.len() || i == schema.pk_col as usize {
            return Err(schema_err(format!("bad increment column {col}")));
        }
        let next = match (schema.columns[i].ty, &values[i], delta) {
            (ColType::I64, ColValue::I64(v), crate::sql_rows::RowIncrDelta::Int(d)) => {
                ColValue::I64(
                    v.checked_add(*d)
                        .ok_or_else(|| schema_err("integer increment overflow"))?,
                )
            }
            (ColType::F64, ColValue::F64(v), crate::sql_rows::RowIncrDelta::Float(d)) => {
                let n = *v + d;
                if n.is_finite() {
                    ColValue::F64(n)
                } else {
                    return Err(schema_err("float increment overflow"));
                }
            }
            (ColType::F64, ColValue::F64(v), crate::sql_rows::RowIncrDelta::Int(d)) => {
                let n = *v + *d as f64;
                if n.is_finite() {
                    ColValue::F64(n)
                } else {
                    return Err(schema_err("float increment overflow"));
                }
            }
            (ColType::I64, _, crate::sql_rows::RowIncrDelta::Float(_)) => {
                return Err(schema_err("HINCRBYFLOAT requires a double column"));
            }
            (_, ColValue::Null, _) => return Err(schema_err("cannot increment NULL SQL column")),
            _ => return Err(schema_err("increment requires a numeric SQL column")),
        };
        values[i] = next;
        self.stage_row_put(stage, db, table, pk, &values, false, false)
            .await
    }
}
