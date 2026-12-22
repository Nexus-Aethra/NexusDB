use std::sync::Arc;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::row::{self, ColValue};
use crate::schema::TableSchema;

use super::types::{TxnStage, schema_err};

impl StorageEngine {
    pub(super) async fn stage_read(
        &mut self,
        stage: &TxnStage,
        db: &str,
        table: &str,
        pkey: &[u8],
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        if let Some(st) = stage.tables.get(&(db.to_string(), table.to_string()))
            && let Some(v) = st.overlay.get(pkey)
        {
            return Ok(v.clone());
        }
        self.get_physical(db, table, pkey).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn stage_row_put(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
        values: &[ColValue],
        count_delta: bool,
        insert_only: bool,
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let new_bytes = row::encode_row(&schema, values).map_err(schema_err)?;
        let rk = ks::encode_string(pk);
        let old = self.stage_read(stage, db, table, &rk).await?;
        if insert_only && old.is_some() {
            return Err(schema_err("duplicate primary key"));
        }
        let old_values = match &old {
            Some(bytes) if bytes.first() == Some(&row::TAG_ROW) => {
                Some(row::decode_row(&schema, bytes).map_err(schema_err)?)
            }
            Some(_) => return Err(RegistryError::WrongType),
            None => None,
        };

        // Staged unique claims (within-transaction conflicts).
        for idx in schema.indexes.iter().filter(|i| i.unique) {
            let new_iv = crate::sql_rows::index_vals_bytes(&schema, idx, values);
            let old_iv = old_values
                .as_ref()
                .and_then(|ov| crate::sql_rows::index_vals_bytes(&schema, idx, ov));
            if new_iv == old_iv {
                continue;
            }
            if let Some(ov) = &old_iv {
                let key = (db.to_string(), table.to_string(), idx.iid, ov.clone());
                if stage
                    .unique_claims
                    .get(&key)
                    .is_some_and(|p| p.as_slice() == pk)
                {
                    stage.unique_claims.remove(&key);
                }
            }
            if let Some(nv) = &new_iv {
                let key = (db.to_string(), table.to_string(), idx.iid, nv.clone());
                if let Some(prev) = stage.unique_claims.get(&key)
                    && prev.as_slice() != pk
                {
                    return Err(schema_err(format!(
                        "duplicate key on unique column '{}' (within transaction)",
                        schema.columns[idx.col as usize].name
                    )));
                }
                stage.unique_claims.insert(key, pk.to_vec());
            }
        }

        // Committed unique values held by *other* rows, excluding rows that
        // this transaction has already deleted or changed in the staged view.
        for idx in schema.indexes.iter().filter(|i| i.unique) {
            let Some(nv) = crate::sql_rows::index_vals_bytes(&schema, idx, values) else {
                continue;
            };
            let Some(root) = self.open_table(db, table).await? else {
                continue;
            };
            let prefix = ks::index_value_prefix(idx.iid, &nv);
            let mut candidates: Vec<Vec<u8>> = Vec::new();
            {
                let mut visit = |k: &[u8], _v: &[u8]| {
                    if let Some((_, other_pk)) = ks::split_index_val(&k[5..])
                        && other_pk != pk
                    {
                        candidates.push(other_pk.to_vec());
                    }
                    std::ops::ControlFlow::Continue(())
                };
                self.table_scan_prefix_engine(db, table, root, &prefix, &mut visit)
                    .await?;
            }
            for other_pk in candidates {
                let other_rk = ks::encode_string(&other_pk);
                let Some(other_row) = self.stage_read(stage, db, table, &other_rk).await? else {
                    continue;
                };
                if other_row.first() != Some(&row::TAG_ROW) {
                    continue;
                }
                let other_values = row::decode_row(&schema, &other_row).map_err(schema_err)?;
                if crate::sql_rows::index_vals_bytes(&schema, idx, &other_values).as_deref()
                    == Some(nv.as_slice())
                {
                    let colnames = if idx.cols.len() == 1 {
                        schema.columns[idx.cols[0] as usize].name.clone()
                    } else {
                        idx.cols
                            .iter()
                            .map(|&c| schema.columns[c as usize].name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    return Err(schema_err(format!(
                        "duplicate key on unique columns ({colnames})"
                    )));
                }
            }
        }

        let mut feeds: Vec<(u32, Vec<u8>)> = Vec::new();
        for idx in &schema.indexes {
            if let Some(nv) = crate::sql_rows::index_vals_bytes(&schema, idx, values) {
                feeds.push((idx.iid, nv));
            }
        }
        for (iid, nv) in &feeds {
            stage
                .bloom_feeds
                .push((db.to_string(), table.to_string(), *iid, nv.clone()));
        }
        let st = stage
            .tables
            .get_mut(&(db.to_string(), table.to_string()))
            .expect("staged table exists");
        st.overlay.insert(rk, Some(new_bytes));
        for idx in &schema.indexes {
            let new_iv = crate::sql_rows::index_vals_bytes(&schema, idx, values);
            let old_iv = old_values
                .as_ref()
                .and_then(|ov| crate::sql_rows::index_vals_bytes(&schema, idx, ov));
            if old_iv == new_iv {
                continue;
            }
            if let Some(ov) = old_iv {
                st.overlay
                    .insert(ks::encode_index_entry(idx.iid, &ov, pk), None);
            }
            if let Some(nv) = new_iv {
                st.overlay
                    .insert(ks::encode_index_entry(idx.iid, &nv, pk), Some(Vec::new()));
            }
        }
        if count_delta && old.is_none() {
            *stage
                .row_delta
                .entry((db.to_string(), table.to_string()))
                .or_insert(0) += 1;
        }
        Ok(())
    }

    pub(super) async fn stage_row_delete(
        &mut self,
        stage: &mut TxnStage,
        db: &str,
        table: &str,
        pk: &[u8],
    ) -> Result<(), RegistryError> {
        let schema: Arc<TableSchema> = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| schema_err(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let old = self.stage_read(stage, db, table, &rk).await?;
        let Some(old_bytes) = old else {
            return Ok(());
        };
        if old_bytes.first() == Some(&row::TAG_ROW) {
            let old_values = row::decode_row(&schema, &old_bytes).map_err(schema_err)?;
            for idx in schema.indexes.iter().filter(|i| i.unique) {
                if let Some(ov) = crate::sql_rows::index_vals_bytes(&schema, idx, &old_values) {
                    let key = (db.to_string(), table.to_string(), idx.iid, ov);
                    if stage
                        .unique_claims
                        .get(&key)
                        .is_some_and(|p| p.as_slice() == pk)
                    {
                        stage.unique_claims.remove(&key);
                    }
                }
            }
            let st = stage
                .tables
                .get_mut(&(db.to_string(), table.to_string()))
                .expect("staged table exists");
            for idx in &schema.indexes {
                if let Some(ov) = crate::sql_rows::index_vals_bytes(&schema, idx, &old_values) {
                    st.overlay
                        .insert(ks::encode_index_entry(idx.iid, &ov, pk), None);
                }
            }
            st.overlay.insert(rk, None);
        } else {
            let st = stage
                .tables
                .get_mut(&(db.to_string(), table.to_string()))
                .expect("staged table exists");
            st.overlay.insert(rk, None);
        }
        *stage
            .row_delta
            .entry((db.to_string(), table.to_string()))
            .or_insert(0) -= 1;
        Ok(())
    }
}
