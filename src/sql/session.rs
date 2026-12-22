//! SqlSession state, lifecycle, transaction control and statement execution.

use super::*;

type OverlayKey = (Arc<str>, Arc<str>, Vec<u8>);
type RowOverlay = HashMap<OverlayKey, Option<Vec<ColValue>>>;

pub(super) struct Savepoint {
    name: String,
    op_len: usize,
    overlay: RowOverlay,
}

/// A protocol-independent SQL session bound to one database namespace.
pub struct SqlSession {
    pub(crate) manager: Arc<ShardManager>,
    pub(crate) db: Arc<str>,
    pub(crate) txn_ops: Vec<BatchOp>,
    pub(super) txn_active: bool,
    pub(super) txn_read_only: bool,
    pub(super) txn_iso: TxnIso,
    pub(super) txn_overlay: RowOverlay,
    pub(super) savepoints: Vec<Savepoint>,
}

impl SqlSession {
    pub(crate) fn new(manager: Arc<ShardManager>, db: Arc<str>) -> Self {
        Self {
            manager,
            db,
            txn_ops: Vec::new(),
            txn_active: false,
            txn_read_only: false,
            txn_iso: TxnIso::default(),
            txn_overlay: HashMap::new(),
            savepoints: Vec::new(),
        }
    }

    pub fn database(&self) -> &str {
        &self.db
    }

    pub fn execute(&mut self, sql: &str, params: &[SqlValue]) -> Result<ExecResult, SqlError> {
        pollster::block_on(self.execute_async(sql, params))
    }

    pub fn query(&mut self, sql: &str, params: &[SqlValue]) -> Result<QueryResult, SqlError> {
        pollster::block_on(self.query_async(sql, params))
    }

    pub fn query_as<T: FromRow>(
        &mut self,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<Vec<T>, SqlError> {
        self.query(sql, params)?
            .rows
            .into_iter()
            .map(|row| T::from_row(&row))
            .collect()
    }

    pub fn query_one<T: FromRow>(&mut self, sql: &str, params: &[SqlValue]) -> Result<T, SqlError> {
        let mut rows = self.query_as::<T>(sql, params)?;
        if rows.is_empty() {
            return Err(SqlError::Internal("query returned no rows".into()));
        }
        Ok(rows.remove(0))
    }

    pub fn query_opt<T: FromRow>(
        &mut self,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<Option<T>, SqlError> {
        Ok(self.query_as::<T>(sql, params)?.into_iter().next())
    }

    pub fn execute_script(&mut self, sql: &str) -> Result<Vec<SqlOutput>, SqlError> {
        let statements = parser::split_sql_statements(sql);
        let mut output = Vec::with_capacity(statements.len());
        for statement in statements {
            let stmt = parser::parse(statement.as_bytes()).map_err(SqlError::Parse)?;
            output.push(pollster::block_on(self.execute_stmt(stmt))?);
        }
        Ok(output)
    }

    pub async fn execute_async(
        &mut self,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<ExecResult, SqlError> {
        let stmt = parse_bound_statement(sql, params)?;
        match self.execute_stmt(stmt).await? {
            SqlOutput::Exec(result) => Ok(result),
            SqlOutput::Query(_) => Err(SqlError::TypeConversion(
                "execute() called for a query; use query()".into(),
            )),
        }
    }

    pub async fn query_async(
        &mut self,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<QueryResult, SqlError> {
        let stmt = parse_bound_statement(sql, params)?;
        ensure_query_statement(&stmt)?;
        match self.execute_stmt(stmt).await? {
            SqlOutput::Query(result) => Ok(result),
            SqlOutput::Exec(_) => Err(SqlError::TypeConversion(
                "query() called for a non-query statement".into(),
            )),
        }
    }

    pub async fn query_as_async<T: FromRow>(
        &mut self,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<Vec<T>, SqlError> {
        self.query_async(sql, params)
            .await?
            .rows
            .into_iter()
            .map(|row| T::from_row(&row))
            .collect()
    }

    /// Begin a read-committed transaction.
    ///
    /// Writes are buffered until [`Self::commit`]. Commit is atomic per shard,
    /// but transactions spanning shards do not have distributed 2PC atomicity.
    pub fn begin(&mut self) -> Result<(), SqlError> {
        self.begin_with(TxnIso::default(), false)
    }

    /// Begin a transaction with an explicit isolation level.
    ///
    /// `SERIALIZABLE` is currently rejected: the embedded executor does not
    /// implement OCC read-set validation.
    pub fn begin_with(&mut self, iso: TxnIso, read_only: bool) -> Result<(), SqlError> {
        if self.txn_active {
            return Err(SqlError::Transaction("transaction already active".into()));
        }
        if iso == TxnIso::Serializable {
            return Err(SqlError::Unsupported(
                "SERIALIZABLE transactions require OCC read-set validation, which is not implemented by the embedded executor".into(),
            ));
        }
        self.txn_active = true;
        self.txn_read_only = read_only;
        self.txn_iso = iso;
        self.txn_ops.clear();
        self.txn_overlay.clear();
        self.savepoints.clear();
        Ok(())
    }

    pub fn commit(&mut self) -> Result<(), SqlError> {
        pollster::block_on(self.commit_inner())
    }

    pub fn rollback(&mut self) -> Result<(), SqlError> {
        if !self.txn_active {
            return Err(SqlError::Transaction("no active transaction".into()));
        }
        self.reset_txn();
        Ok(())
    }

    pub fn savepoint(&mut self, name: &str) -> Result<(), SqlError> {
        self.require_txn()?;
        validate_savepoint_name(name)?;
        self.savepoints.push(Savepoint {
            name: name.to_string(),
            op_len: self.txn_ops.len(),
            overlay: self.txn_overlay.clone(),
        });
        Ok(())
    }

    pub fn rollback_to(&mut self, name: &str) -> Result<(), SqlError> {
        self.require_txn()?;
        let index = self.savepoint_index(name)?;
        let snapshot = self.savepoints[index].overlay.clone();
        let op_len = self.savepoints[index].op_len;
        self.txn_ops.truncate(op_len);
        self.txn_overlay = snapshot;
        self.savepoints.truncate(index + 1);
        Ok(())
    }

    pub fn release_savepoint(&mut self, name: &str) -> Result<(), SqlError> {
        self.require_txn()?;
        let index = self.savepoint_index(name)?;
        self.savepoints.truncate(index);
        Ok(())
    }

    pub(super) fn require_txn(&self) -> Result<(), SqlError> {
        if self.txn_active {
            Ok(())
        } else {
            Err(SqlError::Transaction("no active transaction".into()))
        }
    }

    pub(super) fn require_writable_txn(&self) -> Result<(), SqlError> {
        self.require_txn()?;
        if self.txn_read_only {
            Err(SqlError::Transaction(
                "cannot write in a read-only transaction".into(),
            ))
        } else {
            Ok(())
        }
    }

    pub(super) fn reset_txn(&mut self) {
        self.txn_active = false;
        self.txn_read_only = false;
        self.txn_iso = TxnIso::default();
        self.txn_ops.clear();
        self.txn_overlay.clear();
        self.savepoints.clear();
    }

    pub(super) fn savepoint_index(&self, name: &str) -> Result<usize, SqlError> {
        self.savepoints
            .iter()
            .rposition(|s| s.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| SqlError::Transaction(format!("savepoint not found: {name}")))
    }

    pub(super) async fn commit_inner(&mut self) -> Result<(), SqlError> {
        self.require_txn()?;
        let ops = std::mem::take(&mut self.txn_ops);
        let mut grouped: BTreeMap<usize, Vec<BatchOp>> = BTreeMap::new();
        for op in ops {
            let (db, table, key) = op.locator();
            let shard = self.manager.route(db, table, key.as_ref());
            grouped.entry(shard).or_default().push(op);
        }
        let txn_ops: Vec<BatchOp> = grouped
            .into_values()
            .map(|ops| BatchOp::TxnApply {
                ops,
                read_set: Vec::new(),
            })
            .collect();
        let expected = txn_ops.len();
        let results = self.manager.batch_ops_async(txn_ops).await;
        if results.len() != expected {
            self.reset_txn();
            return Err(SqlError::Transaction(format!(
                "expected {expected} TxnApply results, got {}",
                results.len()
            )));
        }
        let _iso = self.txn_iso;
        let mut failure = None;
        for result in results {
            match result {
                BatchResult::TxnApplied(_) => {}
                BatchResult::Error(message) => {
                    if failure.is_none() {
                        failure = Some(message);
                    }
                }
                other => {
                    if failure.is_none() {
                        failure = Some(format!("unexpected TxnApply result: {other:?}"));
                    }
                }
            }
        }
        self.reset_txn();
        match failure {
            Some(message) => Err(SqlError::Transaction(message)),
            None => Ok(()),
        }
    }

    pub(super) async fn execute_stmt(&mut self, stmt: SqlStmt) -> Result<SqlOutput, SqlError> {
        match stmt {
            SqlStmt::CreateDb { name, page_size } => {
                self.reject_txn_ddl()?;
                let result = match page_size {
                    Some(size) => self.manager.create_db_with_page_size(&name, size),
                    None => self.manager.create_db(&name),
                };
                result.map_err(map_shard_error)?;
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::CreateTable {
                table,
                schema,
                if_not_exists,
                page_size,
            } => {
                self.reject_txn_ddl()?;
                if if_not_exists {
                    match self.load_schema(&table).await {
                        Ok(_) => return Ok(SqlOutput::Exec(ExecResult::default())),
                        Err(SqlError::TableNotFound(_)) => {}
                        Err(error) => return Err(error),
                    }
                }
                let schema = Arc::new(schema);
                let results = self
                    .manager
                    .broadcast_batch_async(BatchOp::SetSchemaOp {
                        db: self.db.clone(),
                        table: Arc::from(table.as_str()),
                        bytes: schema.encode(),
                        page_size,
                    })
                    .await;
                ensure_unit_results(results, "SetSchemaOp")?;
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::Insert { table, cols, rows } => {
                self.insert(table, cols, rows).await.map(SqlOutput::Exec)
            }
            SqlStmt::Select {
                table,
                items,
                conds,
                limit,
                order,
                offset,
                group_by,
                having,
                ..
            } => {
                if !group_by.is_empty() || !having.is_true() {
                    return Err(SqlError::Unsupported(
                        "GROUP BY/HAVING are not supported by the embedded executor".into(),
                    ));
                }
                self.select(table, items, conds, order, limit, offset)
                    .await
                    .map(SqlOutput::Query)
            }
            SqlStmt::Update { table, sets, conds } => {
                self.update(table, sets, conds).await.map(SqlOutput::Exec)
            }
            SqlStmt::Delete { table, conds } => {
                self.delete(table, conds).await.map(SqlOutput::Exec)
            }
            SqlStmt::DropTable { table } => {
                self.reject_txn_ddl()?;
                self.load_schema(&table).await?;
                let results = self
                    .manager
                    .broadcast_batch_async(BatchOp::DropTableOp {
                        db: self.db.clone(),
                        table: Arc::from(table.as_str()),
                    })
                    .await;
                ensure_unit_results(results, "DropTableOp")?;
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::Use { db } => {
                self.reject_txn_ddl()?;
                if self.manager.db_view().id_of(&db).is_none() {
                    return Err(SqlError::Storage(format!("database not found: {db}")));
                }
                self.db = Arc::from(db.as_str());
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::Describe { table } => self.describe(&table).await.map(SqlOutput::Query),
            SqlStmt::Begin { iso, read_only } => {
                self.begin_with(iso.unwrap_or_default(), read_only.unwrap_or(false))?;
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::Commit => {
                self.commit_inner().await?;
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::Rollback => {
                self.rollback()?;
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::Savepoint { name } => {
                self.savepoint(&name)?;
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::RollbackTo { name } => {
                self.rollback_to(&name)?;
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::Release { name } => {
                self.release_savepoint(&name)?;
                Ok(SqlOutput::Exec(ExecResult::default()))
            }
            SqlStmt::SetStub => Err(SqlError::Unsupported(
                "SET statements are not supported by the embedded executor".into(),
            )),
            other => Err(SqlError::Unsupported(format!("{other:?}"))),
        }
    }

    pub(super) fn reject_txn_ddl(&self) -> Result<(), SqlError> {
        if self.txn_active {
            Err(SqlError::Transaction(
                "DDL and USE are not supported inside an active transaction".into(),
            ))
        } else {
            Ok(())
        }
    }

    pub(super) async fn load_schema(&mut self, table: &str) -> Result<Arc<TableSchema>, SqlError> {
        let results = self
            .manager
            .batch_ops_async(vec![BatchOp::GetSchemaOp {
                db: self.db.clone(),
                table: Arc::from(table),
            }])
            .await;
        let result = results
            .into_iter()
            .next()
            .ok_or_else(|| SqlError::Internal("GetSchemaOp returned no result".into()))?;
        let bytes = match result {
            BatchResult::GetValue(Some(bytes)) => bytes,
            BatchResult::GetValue(None) => return Err(SqlError::TableNotFound(table.into())),
            BatchResult::Error(message) => return Err(map_batch_error(message)),
            other => {
                return Err(SqlError::Internal(format!(
                    "unexpected GetSchemaOp result: {other:?}"
                )));
            }
        };
        let schema = Arc::new(TableSchema::decode(&bytes).map_err(|error| {
            SqlError::Storage(format!("invalid schema for table {table}: {error}"))
        })?);
        validate_schema(&schema, table)?;
        Ok(schema)
    }
}
