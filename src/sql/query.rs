//! Embedded SQL SELECT/COUNT/read/describe execution.

use super::*;

impl SqlSession {
    pub(super) async fn select(
        &mut self,
        table: String,
        items: Vec<parser::SelectItem>,
        conds: Pred<Cond>,
        order: Vec<(String, bool)>,
        limit: Option<u32>,
        offset: Option<u32>,
    ) -> Result<QueryResult, SqlError> {
        let schema = self.load_schema(&table).await?;
        validate_pred(&schema, &table, &conds)?;
        if let [
            parser::SelectItem::Agg {
                func: AggFn::Count,
                arg,
                distinct,
                alias,
            },
        ] = items.as_slice()
        {
            let projection =
                CountProjection::new(&schema, &table, arg.as_ref(), *distinct, alias.clone())?;
            return self
                .select_count(
                    &table,
                    &schema,
                    projection,
                    &conds,
                    &order,
                    SelectPagination { limit, offset },
                )
                .await;
        }
        let (projection, columns): (Vec<(usize, String)>, Vec<ColumnMeta>) = if items.is_empty() {
            let visible = visible_columns(&schema);
            let projection = visible
                .iter()
                .map(|index| (*index, schema.columns[*index].name.clone()))
                .collect();
            let columns = visible
                .iter()
                .map(|index| column_meta(&schema.columns[*index]))
                .collect();
            (projection, columns)
        } else {
            let mut indices = Vec::with_capacity(items.len());
            let mut names = Vec::with_capacity(items.len());
            let mut metas = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    parser::SelectItem::Col { name, alias } => {
                        let index = find_column(&schema, &table, &name)? as usize;
                        let output_name = alias.unwrap_or(name);
                        let mut meta = column_meta(&schema.columns[index]);
                        meta.name = output_name.clone();
                        indices.push(index);
                        names.push(output_name);
                        metas.push(meta);
                    }
                    other => {
                        return Err(SqlError::Unsupported(format!(
                            "projection is not supported: {other:?}"
                        )));
                    }
                }
            }
            (indices.into_iter().zip(names).collect(), metas)
        };
        let order_keys = resolve_order_keys(&schema, &table, &columns, &order)?;
        let pk = extract_pk_equality(&schema, &table, &conds)?;
        let rows = self.read_rows(&table, &schema, pk).await?;
        let columns: Arc<[ColumnMeta]> = Arc::from(columns);
        let mut projected = Vec::new();
        for stored in rows {
            if !eval_pred(&schema, &table, &stored.values, &conds) {
                continue;
            }
            let values = projection
                .iter()
                .map(|(index, _)| {
                    col_to_public(
                        schema.columns[*index].ty,
                        stored.values.get(*index).unwrap_or(&ColValue::Null),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            projected.push(ProjectedRow {
                source: stored,
                values,
            });
        }
        if !order_keys.is_empty() {
            projected.sort_by(|left, right| {
                for (key, desc) in &order_keys {
                    let ordering = match key {
                        OrderKey::Output(index) => compare_public(
                            left.values.get(*index).unwrap_or(&SqlValue::Null),
                            right.values.get(*index).unwrap_or(&SqlValue::Null),
                        ),
                        OrderKey::Source(index) => compare_col(
                            left.source.values.get(*index).unwrap_or(&ColValue::Null),
                            right.source.values.get(*index).unwrap_or(&ColValue::Null),
                        )
                        .unwrap_or(Ordering::Equal),
                    };
                    let ordering = if *desc { ordering.reverse() } else { ordering };
                    if ordering != Ordering::Equal {
                        return ordering;
                    }
                }
                left.source.pk.cmp(&right.source.pk)
            });
        }
        let offset = offset.unwrap_or(0) as usize;
        let limit = limit.map(|value| value as usize).unwrap_or(usize::MAX);
        let rows = projected
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|row| Row {
                columns: columns.clone(),
                values: row.values,
            })
            .collect();
        Ok(QueryResult {
            columns: columns.to_vec(),
            rows,
        })
    }

    pub(super) async fn select_count(
        &mut self,
        table: &str,
        schema: &TableSchema,
        projection: CountProjection,
        conds: &Pred<Cond>,
        order: &[(String, bool)],
        pagination: SelectPagination,
    ) -> Result<QueryResult, SqlError> {
        let columns = vec![ColumnMeta {
            name: projection.name,
            ty: SqlType::Int,
            nullable: false,
        }];
        let _order_keys = resolve_order_keys(schema, table, &columns, order)?;
        let pk = extract_pk_equality(schema, table, conds)?;
        let rows = self.read_rows(table, schema, pk).await?;
        let mut count = 0_u64;
        let mut distinct_values = BTreeSet::new();
        for stored in rows {
            if !eval_pred(schema, table, &stored.values, conds) {
                continue;
            }
            if let Some(index) = projection.column_index {
                let value = stored.values.get(index).unwrap_or(&ColValue::Null);
                if *value == ColValue::Null {
                    continue;
                }
                if projection.distinct {
                    distinct_values.insert(distinct_col_key(value));
                    continue;
                }
            }
            count += 1;
        }
        if projection.distinct {
            count = distinct_values.len() as u64;
        }
        let count = i64::try_from(count)
            .map_err(|_| SqlError::Internal("COUNT result exceeds i64".into()))?;
        let columns: Arc<[ColumnMeta]> = Arc::from(columns);
        let mut rows = Vec::new();
        if pagination.offset.unwrap_or(0) == 0 && pagination.limit != Some(0) {
            rows.push(Row {
                columns: columns.clone(),
                values: vec![SqlValue::Int(count)],
            });
        }
        Ok(QueryResult {
            columns: columns.to_vec(),
            rows,
        })
    }

    pub(super) async fn read_rows(
        &mut self,
        table: &str,
        schema: &TableSchema,
        pk: Option<Vec<u8>>,
    ) -> Result<Vec<StoredRow>, SqlError> {
        let table_arc: Arc<str> = Arc::from(table);
        let mut rows: BTreeMap<Vec<u8>, Vec<ColValue>> = BTreeMap::new();
        if let Some(pk) = pk {
            let key = (self.db.clone(), table_arc.clone(), pk.clone());
            if let Some(value) = self.txn_overlay.get(&key) {
                if let Some(values) = value {
                    rows.insert(pk, values.clone());
                }
            } else {
                let results = self
                    .manager
                    .batch_ops_async(vec![BatchOp::RowGet {
                        db: self.db.clone(),
                        table: table_arc,
                        pk: pk.clone(),
                    }])
                    .await;
                let result = results
                    .into_iter()
                    .next()
                    .ok_or_else(|| SqlError::Internal("RowGet returned no result".into()))?;
                match result {
                    BatchResult::GetValue(Some(bytes)) => {
                        let values = decode_row(schema, &bytes).map_err(row_storage_error)?;
                        rows.insert(pk, values);
                    }
                    BatchResult::GetValue(None) => {}
                    BatchResult::Error(message) => return Err(map_batch_error(message)),
                    other => {
                        return Err(SqlError::Internal(format!(
                            "unexpected RowGet result: {other:?}"
                        )));
                    }
                }
            }
        } else {
            let results = self
                .manager
                .broadcast_batch_async(BatchOp::TableScan {
                    db: self.db.clone(),
                    table: table_arc.clone(),
                    limit: 0,
                })
                .await;
            for result in results {
                match result {
                    BatchResult::Rows(entries) => {
                        for (_, pk, bytes) in entries {
                            let values = decode_row(schema, &bytes).map_err(row_storage_error)?;
                            rows.insert(pk, values);
                        }
                    }
                    BatchResult::Error(message) => return Err(map_batch_error(message)),
                    other => {
                        return Err(SqlError::Internal(format!(
                            "unexpected TableScan result: {other:?}"
                        )));
                    }
                }
            }
            for ((db, scanned_table, pk), value) in &self.txn_overlay {
                if db.as_ref() == self.db.as_ref() && scanned_table.as_ref() == table {
                    match value {
                        Some(values) => {
                            rows.insert(pk.clone(), values.clone());
                        }
                        None => {
                            rows.remove(pk);
                        }
                    }
                }
            }
        }
        Ok(rows
            .into_iter()
            .map(|(pk, values)| StoredRow { pk, values })
            .collect())
    }

    pub(super) async fn describe(&mut self, table: &str) -> Result<QueryResult, SqlError> {
        let schema = self.load_schema(table).await?;
        let columns: Arc<[ColumnMeta]> = Arc::from([
            ColumnMeta {
                name: "Field".into(),
                ty: SqlType::Str,
                nullable: false,
            },
            ColumnMeta {
                name: "Type".into(),
                ty: SqlType::Str,
                nullable: false,
            },
            ColumnMeta {
                name: "Null".into(),
                ty: SqlType::Str,
                nullable: false,
            },
            ColumnMeta {
                name: "Key".into(),
                ty: SqlType::Str,
                nullable: false,
            },
            ColumnMeta {
                name: "Default".into(),
                ty: SqlType::Str,
                nullable: true,
            },
            ColumnMeta {
                name: "Extra".into(),
                ty: SqlType::Str,
                nullable: true,
            },
        ]);
        let mut rows = Vec::new();
        for index in visible_columns(&schema) {
            let column = &schema.columns[index];
            let key = if index as u16 == schema.pk_col {
                "PRI"
            } else if schema.indexes.iter().any(|i| i.col == index as u16) {
                "MUL"
            } else {
                ""
            };
            let default = column
                .default
                .as_ref()
                .map(|default| SqlValue::Str(render_default(default)));
            let extra = matches!(column.default, Some(ColDefault::Serial))
                .then(|| SqlValue::Str("auto_increment".into()));
            rows.push(Row {
                columns: columns.clone(),
                values: vec![
                    SqlValue::Str(column.name.clone()),
                    SqlValue::Str(sql_type_name(column.ty).into()),
                    SqlValue::Str(if column.nullable { "YES" } else { "NO" }.into()),
                    SqlValue::Str(key.into()),
                    default.unwrap_or(SqlValue::Null),
                    extra.unwrap_or(SqlValue::Null),
                ],
            });
        }
        Ok(QueryResult {
            columns: columns.to_vec(),
            rows,
        })
    }
}
