//! Embedded SQL DML execution (INSERT/UPDATE/DELETE).

use super::*;

impl SqlSession {
    pub(super) async fn insert(
        &mut self,
        table: String,
        cols: Vec<String>,
        rows: Vec<Vec<parser::SqlValue>>,
    ) -> Result<ExecResult, SqlError> {
        let schema = self.load_schema(&table).await?;
        if self.txn_active {
            self.require_writable_txn()?;
        }
        reject_global_unique_writes(&schema, "INSERT")?;
        let table_arc: Arc<str> = Arc::from(table.as_str());
        let mut ops = Vec::with_capacity(rows.len());
        let mut overlay = Vec::with_capacity(rows.len());
        let mut pks = Vec::with_capacity(rows.len());
        let mut inserted_keys = BTreeSet::new();
        let mut last_insert_id = None;
        for row in rows {
            let values = build_insert_row(&schema, &cols, &row)?;
            encode_row(&schema, &values).map_err(row_storage_error)?;
            let pk = primary_key_bytes(&schema, &values)?;
            if !inserted_keys.insert(pk.clone()) {
                return Err(SqlError::Constraint(
                    "duplicate primary key within INSERT".into(),
                ));
            }
            if self.txn_active
                && !self
                    .read_rows(&table, &schema, Some(pk.clone()))
                    .await?
                    .is_empty()
            {
                return Err(SqlError::Constraint("duplicate primary key".into()));
            }
            last_insert_id = match values.get(schema.pk_col as usize) {
                Some(ColValue::I64(value)) => Some(*value),
                _ => None,
            };
            ops.push(BatchOp::RowInsert {
                db: self.db.clone(),
                table: table_arc.clone(),
                pk: pk.clone(),
                values: values.clone(),
            });
            pks.push(pk.clone());
            overlay.push(((self.db.clone(), table_arc.clone(), pk), Some(values)));
        }
        let affected = ops.len() as u64;
        if self.txn_active {
            self.txn_ops.extend(ops);
            self.txn_overlay.extend(overlay);
        } else {
            let gets = pks
                .into_iter()
                .map(|pk| BatchOp::RowGet {
                    db: self.db.clone(),
                    table: table_arc.clone(),
                    pk,
                })
                .collect();
            let existing = self.manager.batch_ops_async(gets).await;
            for result in existing {
                match result {
                    BatchResult::GetValue(None) => {}
                    BatchResult::GetValue(Some(_)) => {
                        return Err(SqlError::Constraint("duplicate primary key".into()));
                    }
                    BatchResult::Error(message) => return Err(map_batch_error(message)),
                    other => {
                        return Err(SqlError::Internal(format!(
                            "unexpected RowGet result: {other:?}"
                        )));
                    }
                }
            }
            let expected = ops.len();
            let results = self.manager.batch_ops_async(ops).await;
            ensure_insert_results(&results, expected)?;
        }
        Ok(ExecResult {
            affected,
            last_insert_id,
        })
    }

    pub(super) async fn update(
        &mut self,
        table: String,
        sets: Vec<(String, parser::SqlValue)>,
        conds: Pred<Cond>,
    ) -> Result<ExecResult, SqlError> {
        let schema = self.load_schema(&table).await?;
        if self.txn_active {
            self.require_writable_txn()?;
        }
        reject_global_unique_writes(&schema, "UPDATE")?;
        let sets = build_update_sets(&schema, &table, sets)?;
        validate_pred(&schema, &table, &conds)?;
        if sets.is_empty() {
            return Ok(ExecResult::default());
        }
        let pk = extract_pk_equality(&schema, &table, &conds)?;
        let rows = self.read_rows(&table, &schema, pk).await?;
        let table_arc: Arc<str> = Arc::from(table.as_str());
        let mut ops = Vec::new();
        let mut overlay = Vec::new();
        for stored in rows {
            if !eval_pred(&schema, &table, &stored.values, &conds) {
                continue;
            }
            ops.push(BatchOp::RowUpdate {
                db: self.db.clone(),
                table: table_arc.clone(),
                pk: stored.pk.clone(),
                sets: sets.clone(),
            });
            if self.txn_active {
                let mut values = stored.values.clone();
                for (index, set) in &sets {
                    values[*index as usize] = match set {
                        SetVal::Val(value) => value.clone(),
                        SetVal::Expr(expression) => eval_row_expr(expression, &stored.values),
                    };
                }
                encode_row(&schema, &values).map_err(row_storage_error)?;
                overlay.push((
                    (self.db.clone(), table_arc.clone(), stored.pk),
                    Some(values),
                ));
            }
        }
        let mut affected = ops.len() as u64;
        if self.txn_active {
            self.txn_ops.extend(ops);
            self.txn_overlay.extend(overlay);
        } else if !ops.is_empty() {
            let expected = ops.len();
            let results = self.manager.batch_ops_async(ops).await;
            affected = count_mutation_results(&results, expected, "RowUpdate")?;
        }
        Ok(ExecResult {
            affected,
            last_insert_id: None,
        })
    }

    pub(super) async fn delete(
        &mut self,
        table: String,
        conds: Pred<Cond>,
    ) -> Result<ExecResult, SqlError> {
        let schema = self.load_schema(&table).await?;
        if self.txn_active {
            self.require_writable_txn()?;
        }
        validate_pred(&schema, &table, &conds)?;
        let pk = extract_pk_equality(&schema, &table, &conds)?;
        let rows = self.read_rows(&table, &schema, pk).await?;
        let table_arc: Arc<str> = Arc::from(table.as_str());
        let mut ops = Vec::new();
        let mut overlay = Vec::new();
        for stored in rows {
            if !eval_pred(&schema, &table, &stored.values, &conds) {
                continue;
            }
            ops.push(BatchOp::RowDelete {
                db: self.db.clone(),
                table: table_arc.clone(),
                pk: stored.pk.clone(),
            });
            if self.txn_active {
                overlay.push(((self.db.clone(), table_arc.clone(), stored.pk), None));
            }
        }
        let mut affected = ops.len() as u64;
        if self.txn_active {
            self.txn_ops.extend(ops);
            self.txn_overlay.extend(overlay);
        } else if !ops.is_empty() {
            let expected = ops.len();
            let results = self.manager.batch_ops_async(ops).await;
            affected = count_mutation_results(&results, expected, "RowDelete")?;
        }
        Ok(ExecResult {
            affected,
            last_insert_id: None,
        })
    }
}
