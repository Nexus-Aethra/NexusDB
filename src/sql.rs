//! In-process SQL sessions for the embedded API.
//!
//! Public types are protocol-independent. The executor is implemented on top
//! of the existing SQL parser and ShardManager task API.
//!
//! Transactions buffer writes and provide read-your-writes through an overlay.
//! Commit applies one `TxnApply` batch per shard; this is not distributed 2PC,
//! so a failure after another shard has committed can leave partial effects.
//! `SERIALIZABLE` is rejected because read-set validation is not implemented.
//!
//! The embedded executor currently targets single-table CRUD and queries:
//! `CREATE DATABASE/TABLE`, `INSERT`, `SELECT`, `UPDATE`, `DELETE`, `DROP TABLE`,
//! `USE`, `DESCRIBE`, parameter binding, ordering/pagination, and `COUNT`.
//! JOINs, subqueries, derived tables, `GROUP BY`/`HAVING`, `DISTINCT`, general
//! expression projections, `ALTER TABLE`, `CREATE INDEX`, and system-catalog
//! queries are not supported here and return [`SqlError::Unsupported`].
//! `COUNT(DISTINCT column)` is supported, but `SELECT DISTINCT` is not.
//! `REPEATABLE READ` maps to `SERIALIZABLE` in the parser and is rejected too.
//! Multi-row autocommit INSERT preflights existing primary keys, but concurrent
//! conflicts or cross-shard I/O failures can still leave earlier rows committed;
//! it is not a distributed transaction.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};

use network::protocol::sql as parser;
use network::protocol::sql::{AggFn, CmpOp, Cond, Pred, ScalarExpr, SqlStmt};
use shard_manager::{BatchOp, BatchResult, ShardError, ShardManager};
use storage::row::{ColValue, RowArith, RowExpr, SetVal, decode_row, encode_row, eval_row_expr};
use storage::schema::{ColDefault, ColType, TableSchema};

pub use network::protocol::sql::TxnIso;

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum SqlError {
    #[error("SQL parse error: {0}")]
    Parse(String),
    #[error("SQL bind error: {0}")]
    Bind(String),
    #[error("unknown column: {0}")]
    ColumnNotFound(String),
    #[error("type conversion error: {0}")]
    TypeConversion(String),
    #[error("table not found: {0}")]
    TableNotFound(String),
    #[error("constraint violation: {0}")]
    Constraint(String),
    #[error("transaction error: {0}")]
    Transaction(String),
    #[error("unsupported SQL in embedded executor: {0}")]
    Unsupported(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("internal SQL error: {0}")]
    Internal(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlType {
    Bool,
    Int,
    Float,
    Decimal { precision: u8, scale: u8 },
    Str,
    Bytes,
    Json,
    Date,
    Time,
    Timestamp,
    Uuid,
}

impl From<ColType> for SqlType {
    fn from(value: ColType) -> Self {
        match value {
            ColType::Bool => Self::Bool,
            ColType::I64 => Self::Int,
            ColType::F64 => Self::Float,
            ColType::Decimal { precision, scale } => Self::Decimal { precision, scale },
            ColType::Str => Self::Str,
            ColType::Bytes => Self::Bytes,
            ColType::Json => Self::Json,
            ColType::Date => Self::Date,
            ColType::Time => Self::Time,
            ColType::Timestamp => Self::Timestamp,
            ColType::Uuid => Self::Uuid,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Decimal { value: i128, scale: u8 },
    Str(String),
    Bytes(Vec<u8>),
    Json(Vec<u8>),
    Date(i32),
    Time(i64),
    Timestamp(i64),
    Uuid([u8; 16]),
}

impl From<bool> for SqlValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}
impl From<i64> for SqlValue {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}
impl From<i32> for SqlValue {
    fn from(v: i32) -> Self {
        Self::Int(v as i64)
    }
}
impl From<f64> for SqlValue {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}
impl From<f32> for SqlValue {
    fn from(v: f32) -> Self {
        Self::Float(v as f64)
    }
}
impl From<String> for SqlValue {
    fn from(v: String) -> Self {
        Self::Str(v)
    }
}
impl From<&str> for SqlValue {
    fn from(v: &str) -> Self {
        Self::Str(v.to_owned())
    }
}
impl From<Vec<u8>> for SqlValue {
    fn from(v: Vec<u8>) -> Self {
        Self::Bytes(v)
    }
}
impl From<&[u8]> for SqlValue {
    fn from(v: &[u8]) -> Self {
        Self::Bytes(v.to_vec())
    }
}
impl<T: Into<SqlValue>> From<Option<T>> for SqlValue {
    fn from(v: Option<T>) -> Self {
        v.map(Into::into).unwrap_or(Self::Null)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnMeta {
    pub name: String,
    pub ty: SqlType,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub(crate) columns: Arc<[ColumnMeta]>,
    pub values: Vec<SqlValue>,
}

impl Row {
    pub fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }
    pub fn values(&self) -> &[SqlValue] {
        &self.values
    }

    pub fn get<T: FromValue>(&self, name: &str) -> Result<T, SqlError> {
        let index = self
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| SqlError::ColumnNotFound(name.to_string()))?;
        T::from_value(self.values.get(index).unwrap_or(&SqlValue::Null))
    }

    pub fn get_at<T: FromValue>(&self, index: usize) -> Result<T, SqlError> {
        T::from_value(self.values.get(index).unwrap_or(&SqlValue::Null))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Row>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecResult {
    pub affected: u64,
    pub last_insert_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlOutput {
    Query(QueryResult),
    Exec(ExecResult),
}

pub trait FromValue: Sized {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError>;
}

impl FromValue for SqlValue {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError> {
        Ok(value.clone())
    }
}
impl FromValue for bool {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError> {
        match value {
            SqlValue::Bool(v) => Ok(*v),
            SqlValue::Int(v) if *v == 0 || *v == 1 => Ok(*v == 1),
            _ => Err(SqlError::TypeConversion(format!(
                "expected bool, got {value:?}"
            ))),
        }
    }
}
impl FromValue for i64 {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError> {
        match value {
            SqlValue::Int(v) => Ok(*v),
            _ => Err(SqlError::TypeConversion(format!(
                "expected int, got {value:?}"
            ))),
        }
    }
}
impl FromValue for i32 {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError> {
        i64::from_value(value)?
            .try_into()
            .map_err(|_| SqlError::TypeConversion("integer out of range".into()))
    }
}
impl FromValue for f64 {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError> {
        match value {
            SqlValue::Float(v) => Ok(*v),
            SqlValue::Int(v) => Ok(*v as f64),
            _ => Err(SqlError::TypeConversion(format!(
                "expected float, got {value:?}"
            ))),
        }
    }
}
impl FromValue for f32 {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError> {
        Ok(f64::from_value(value)? as f32)
    }
}
impl FromValue for String {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError> {
        match value {
            SqlValue::Str(v) => Ok(v.clone()),
            SqlValue::Bytes(v) => String::from_utf8(v.clone())
                .map_err(|_| SqlError::TypeConversion("invalid UTF-8".into())),
            _ => Err(SqlError::TypeConversion(format!(
                "expected string, got {value:?}"
            ))),
        }
    }
}
impl FromValue for Vec<u8> {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError> {
        match value {
            SqlValue::Bytes(v) | SqlValue::Json(v) => Ok(v.clone()),
            SqlValue::Str(v) => Ok(v.as_bytes().to_vec()),
            _ => Err(SqlError::TypeConversion(format!(
                "expected bytes, got {value:?}"
            ))),
        }
    }
}
impl<T: FromValue> FromValue for Option<T> {
    fn from_value(value: &SqlValue) -> Result<Self, SqlError> {
        if value == &SqlValue::Null {
            Ok(None)
        } else {
            T::from_value(value).map(Some)
        }
    }
}

pub trait FromRow: Sized {
    fn from_row(row: &Row) -> Result<Self, SqlError>;
}

type OverlayKey = (Arc<str>, Arc<str>, Vec<u8>);
type RowOverlay = HashMap<OverlayKey, Option<Vec<ColValue>>>;

struct Savepoint {
    name: String,
    op_len: usize,
    overlay: RowOverlay,
}

/// A protocol-independent SQL session bound to one database namespace.
pub struct SqlSession {
    pub(crate) manager: Arc<ShardManager>,
    pub(crate) db: Arc<str>,
    pub(crate) txn_ops: Vec<BatchOp>,
    txn_active: bool,
    txn_read_only: bool,
    txn_iso: TxnIso,
    txn_overlay: RowOverlay,
    savepoints: Vec<Savepoint>,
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

    fn require_txn(&self) -> Result<(), SqlError> {
        if self.txn_active {
            Ok(())
        } else {
            Err(SqlError::Transaction("no active transaction".into()))
        }
    }

    fn require_writable_txn(&self) -> Result<(), SqlError> {
        self.require_txn()?;
        if self.txn_read_only {
            Err(SqlError::Transaction(
                "cannot write in a read-only transaction".into(),
            ))
        } else {
            Ok(())
        }
    }

    fn reset_txn(&mut self) {
        self.txn_active = false;
        self.txn_read_only = false;
        self.txn_iso = TxnIso::default();
        self.txn_ops.clear();
        self.txn_overlay.clear();
        self.savepoints.clear();
    }

    fn savepoint_index(&self, name: &str) -> Result<usize, SqlError> {
        self.savepoints
            .iter()
            .rposition(|s| s.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| SqlError::Transaction(format!("savepoint not found: {name}")))
    }

    async fn commit_inner(&mut self) -> Result<(), SqlError> {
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

    async fn execute_stmt(&mut self, stmt: SqlStmt) -> Result<SqlOutput, SqlError> {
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

    fn reject_txn_ddl(&self) -> Result<(), SqlError> {
        if self.txn_active {
            Err(SqlError::Transaction(
                "DDL and USE are not supported inside an active transaction".into(),
            ))
        } else {
            Ok(())
        }
    }

    async fn load_schema(&mut self, table: &str) -> Result<Arc<TableSchema>, SqlError> {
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

    async fn insert(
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

    async fn select(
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

    async fn select_count(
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

    async fn update(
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

    async fn delete(&mut self, table: String, conds: Pred<Cond>) -> Result<ExecResult, SqlError> {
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

    async fn read_rows(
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

    async fn describe(&mut self, table: &str) -> Result<QueryResult, SqlError> {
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
struct CountProjection {
    column_index: Option<usize>,
    name: String,
    distinct: bool,
}

impl CountProjection {
    fn new(
        schema: &TableSchema,
        table: &str,
        arg: Option<&ScalarExpr>,
        distinct: bool,
        alias: Option<String>,
    ) -> Result<Self, SqlError> {
        let (column_index, label) = match arg {
            None => (None, AggFn::Count.label(None)),
            Some(ScalarExpr::Col(name)) => (
                Some(find_column(schema, table, name)? as usize),
                AggFn::Count.label(Some(name)),
            ),
            Some(_) => {
                return Err(SqlError::Unsupported(
                    "COUNT expressions are not supported by the embedded executor".into(),
                ));
            }
        };
        Ok(Self {
            column_index,
            name: alias.unwrap_or(label),
            distinct,
        })
    }
}

struct SelectPagination {
    limit: Option<u32>,
    offset: Option<u32>,
}

struct StoredRow {
    pk: Vec<u8>,
    values: Vec<ColValue>,
}

struct ProjectedRow {
    source: StoredRow,
    values: Vec<SqlValue>,
}

enum OrderKey {
    Output(usize),
    Source(usize),
}

fn resolve_order_keys(
    schema: &TableSchema,
    table: &str,
    columns: &[ColumnMeta],
    order: &[(String, bool)],
) -> Result<Vec<(OrderKey, bool)>, SqlError> {
    let mut order_keys = Vec::with_capacity(order.len());
    for (name, desc) in order {
        if let Some(index) = columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(name))
        {
            order_keys.push((OrderKey::Output(index), *desc));
        } else {
            let index = find_column(schema, table, name)? as usize;
            order_keys.push((OrderKey::Source(index), *desc));
        }
    }
    Ok(order_keys)
}

fn ensure_query_statement(stmt: &SqlStmt) -> Result<(), SqlError> {
    match stmt {
        SqlStmt::Select { .. } | SqlStmt::Describe { .. } => Ok(()),
        SqlStmt::CreateDb { .. }
        | SqlStmt::CreateTable { .. }
        | SqlStmt::Insert { .. }
        | SqlStmt::Update { .. }
        | SqlStmt::Delete { .. }
        | SqlStmt::DropTable { .. }
        | SqlStmt::CreateIndex { .. }
        | SqlStmt::DdlStub
        | SqlStmt::AlterTable { .. }
        | SqlStmt::SetRespRowAdapter { .. }
        | SqlStmt::Use { .. }
        | SqlStmt::SetStub
        | SqlStmt::Begin { .. }
        | SqlStmt::Commit
        | SqlStmt::Rollback
        | SqlStmt::SetTransaction { .. }
        | SqlStmt::Savepoint { .. }
        | SqlStmt::RollbackTo { .. }
        | SqlStmt::Release { .. } => Err(SqlError::TypeConversion(
            "query() called for a non-query statement; use execute()".into(),
        )),
        _ => Err(SqlError::Unsupported(format!("{stmt:?}"))),
    }
}

fn parse_bound_statement(sql: &str, params: &[SqlValue]) -> Result<SqlStmt, SqlError> {
    let statements = parser::split_sql_statements(sql);
    if statements.len() != 1 {
        return Err(SqlError::Parse(format!(
            "expected exactly one SQL statement, got {}",
            statements.len()
        )));
    }
    let (statement, count) =
        parser::parse_prepared(statements[0].as_bytes()).map_err(SqlError::Parse)?;
    if count as usize != params.len() {
        return Err(SqlError::Bind(format!(
            "expected {count} parameters, got {}",
            params.len()
        )));
    }
    let params = params
        .iter()
        .map(param_to_parser)
        .collect::<Result<Vec<_>, _>>()?;
    parser::bind_params(&statement, &params).map_err(SqlError::Bind)
}

fn param_to_parser(value: &SqlValue) -> Result<parser::SqlValue, SqlError> {
    Ok(match value {
        SqlValue::Null => parser::SqlValue::Null,
        SqlValue::Bool(value) => parser::SqlValue::Int(i64::from(*value)),
        SqlValue::Int(value) => parser::SqlValue::Int(*value),
        SqlValue::Float(value) => parser::SqlValue::Float(*value),
        SqlValue::Decimal { value, scale } => {
            parser::SqlValue::Str(format_decimal(*value, *scale).into_bytes())
        }
        SqlValue::Str(value) => parser::SqlValue::Str(value.as_bytes().to_vec()),
        SqlValue::Bytes(value) | SqlValue::Json(value) => parser::SqlValue::Str(value.clone()),
        SqlValue::Date(value) => {
            parser::SqlValue::Int(i64::from(*value).saturating_mul(86_400_000_000))
        }
        SqlValue::Time(value) | SqlValue::Timestamp(value) => parser::SqlValue::Int(*value),
        SqlValue::Uuid(value) => parser::SqlValue::Str(hex_encode(value).into_bytes()),
    })
}

fn validate_savepoint_name(name: &str) -> Result<(), SqlError> {
    if name.is_empty() {
        Err(SqlError::Transaction(
            "savepoint name must not be empty".into(),
        ))
    } else {
        Ok(())
    }
}

fn map_shard_error(error: ShardError) -> SqlError {
    match error {
        ShardError::TableNotFound { table, .. } => SqlError::TableNotFound(table),
        other => SqlError::Storage(other.to_string()),
    }
}

fn map_batch_error(message: String) -> SqlError {
    if message.contains("duplicate key on unique") || message.contains("duplicate primary key") {
        SqlError::Constraint(message)
    } else {
        SqlError::Storage(message)
    }
}

fn row_storage_error(error: storage::row::RowError) -> SqlError {
    match error {
        storage::row::RowError::NullViolation(_) => SqlError::Constraint(error.to_string()),
        _ => SqlError::Storage(error.to_string()),
    }
}

fn check_batch_results(results: &[BatchResult], operation: &str) -> Result<(), SqlError> {
    for result in results {
        if let BatchResult::Error(message) = result {
            return Err(SqlError::Storage(format!("{operation}: {message}")));
        }
    }
    Ok(())
}

fn ensure_insert_results(results: &[BatchResult], expected: usize) -> Result<(), SqlError> {
    for result in results {
        if let BatchResult::Error(message) = result
            && (message.contains("duplicate primary key")
                || message.contains("duplicate key on unique"))
        {
            return Err(SqlError::Constraint(message.clone()));
        }
    }
    ensure_put_results(results, expected)
}

fn ensure_put_results(results: &[BatchResult], expected: usize) -> Result<(), SqlError> {
    check_batch_results(results, "RowPut")?;
    if results.len() != expected {
        return Err(SqlError::Internal(format!(
            "expected {expected} RowPut results, got {}",
            results.len()
        )));
    }
    if results
        .iter()
        .any(|result| !matches!(result, BatchResult::PutOk))
    {
        return Err(SqlError::Internal("unexpected RowPut result".into()));
    }
    Ok(())
}

fn count_mutation_results(
    results: &[BatchResult],
    expected: usize,
    operation: &str,
) -> Result<u64, SqlError> {
    check_batch_results(results, operation)?;
    if results.len() != expected {
        return Err(SqlError::Internal(format!(
            "expected {expected} {operation} results, got {}",
            results.len()
        )));
    }
    let mut affected = 0u64;
    for result in results {
        match result {
            BatchResult::DeleteExisted(true) => affected += 1,
            BatchResult::DeleteExisted(false) => {}
            other => {
                return Err(SqlError::Internal(format!(
                    "unexpected {operation} result: {other:?}"
                )));
            }
        }
    }
    Ok(affected)
}

fn ensure_unit_results(results: Vec<BatchResult>, operation: &str) -> Result<(), SqlError> {
    if results.is_empty() {
        return Err(SqlError::Internal(format!(
            "{operation} returned no shard results"
        )));
    }
    for result in results {
        match result {
            BatchResult::PutOk => {}
            BatchResult::Error(message) => return Err(SqlError::Storage(message)),
            other => {
                return Err(SqlError::Internal(format!(
                    "unexpected {operation} result: {other:?}"
                )));
            }
        }
    }
    Ok(())
}

fn validate_schema(schema: &TableSchema, table: &str) -> Result<(), SqlError> {
    if schema.columns.is_empty() || schema.pk_col as usize >= schema.columns.len() {
        return Err(SqlError::Storage(format!(
            "invalid schema for table {table}: no valid primary key"
        )));
    }
    Ok(())
}

fn visible_columns(schema: &TableSchema) -> Vec<usize> {
    schema
        .columns
        .iter()
        .enumerate()
        .filter(|(index, column)| {
            column.name != "__rowid" && !schema.dropped.contains(&(*index as u16))
        })
        .map(|(index, _)| index)
        .collect()
}

fn find_column(schema: &TableSchema, table: &str, name: &str) -> Result<u16, SqlError> {
    let local = if let Some((qualifier, column)) = name.split_once('.') {
        if qualifier.eq_ignore_ascii_case(table) {
            column
        } else {
            return Err(SqlError::ColumnNotFound(name.into()));
        }
    } else {
        name
    };
    schema
        .columns
        .iter()
        .enumerate()
        .find(|(index, column)| {
            column.name.eq_ignore_ascii_case(local) && !schema.dropped.contains(&(*index as u16))
        })
        .map(|(index, _)| index as u16)
        .ok_or_else(|| SqlError::ColumnNotFound(name.into()))
}

fn column_meta(column: &storage::schema::Column) -> ColumnMeta {
    ColumnMeta {
        name: column.name.clone(),
        ty: column.ty.into(),
        nullable: column.nullable,
    }
}

fn sql_type_name(ty: ColType) -> &'static str {
    match ty {
        ColType::I64 => "bigint",
        ColType::F64 => "double",
        ColType::Str => "text",
        ColType::Bytes => "blob",
        ColType::Bool => "boolean",
        ColType::Date => "date",
        ColType::Time => "time",
        ColType::Timestamp => "timestamp",
        ColType::Json => "json",
        ColType::Uuid => "uuid",
        ColType::Decimal { .. } => "decimal",
    }
}

fn render_default(default: &ColDefault) -> String {
    match default {
        ColDefault::Lit(value) => format!("{value:?}"),
        ColDefault::Now => "NOW()".into(),
        ColDefault::UuidGenV4 => "uuid_generate_v4()".into(),
        ColDefault::Serial => "auto_increment".into(),
    }
}

fn primary_key_bytes(schema: &TableSchema, values: &[ColValue]) -> Result<Vec<u8>, SqlError> {
    let column = schema
        .columns
        .get(schema.pk_col as usize)
        .ok_or_else(|| SqlError::Storage("schema has no primary key column".into()))?;
    let value = values
        .get(schema.pk_col as usize)
        .unwrap_or(&ColValue::Null);
    primary_key_bytes_for_value(column.ty, value)
}

fn primary_key_bytes_for_value(ty: ColType, value: &ColValue) -> Result<Vec<u8>, SqlError> {
    match (ty, value) {
        (
            ColType::I64 | ColType::Bool | ColType::Date | ColType::Time | ColType::Timestamp,
            ColValue::I64(value),
        ) => Ok(storage::keyspace::encode_idx(*value).to_vec()),
        (ColType::F64, ColValue::F64(value)) if value.is_finite() => {
            Ok(storage::keyspace::encode_f64_ordered(*value).to_vec())
        }
        (ColType::F64, ColValue::F64(_)) => {
            Err(SqlError::Constraint("PRIMARY KEY must be finite".into()))
        }
        (ColType::Decimal { .. }, ColValue::Decimal(value, _)) => {
            Ok(storage::keyspace::encode_i128_ordered(*value).to_vec())
        }
        (ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid, ColValue::Bytes(value))
            if !value.is_empty() =>
        {
            Ok(value.clone())
        }
        (ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid, ColValue::Bytes(_)) => Err(
            SqlError::Constraint("PRIMARY KEY must not be an empty string".into()),
        ),
        (_, ColValue::Null) => Err(SqlError::Constraint("PRIMARY KEY must not be NULL".into())),
        _ => Err(SqlError::TypeConversion("invalid PRIMARY KEY value".into())),
    }
}

fn build_insert_row(
    schema: &TableSchema,
    cols: &[String],
    vals: &[parser::SqlValue],
) -> Result<Vec<ColValue>, SqlError> {
    let mut values = vec![ColValue::Null; schema.columns.len()];
    let mut provided = vec![false; schema.columns.len()];
    let auto_pk = schema
        .columns
        .get(schema.pk_col as usize)
        .filter(|column| column.name == "__rowid")
        .map(|_| schema.pk_col as usize);
    let hidden = |index: usize| auto_pk == Some(index) || schema.dropped.contains(&(index as u16));
    if cols.is_empty() {
        let visible = visible_columns(schema);
        if vals.len() != visible.len() {
            return Err(SqlError::Bind(format!(
                "expected {} values, got {}",
                visible.len(),
                vals.len()
            )));
        }
        for (index, value) in visible.into_iter().zip(vals) {
            values[index] = sql_to_col(schema.columns[index].ty, value)?;
            provided[index] = true;
        }
    } else {
        if cols.len() != vals.len() {
            return Err(SqlError::Bind(
                "column list and VALUES arity mismatch".into(),
            ));
        }
        for (name, value) in cols.iter().zip(vals) {
            if name.eq_ignore_ascii_case("__rowid") {
                return Err(SqlError::Constraint(
                    "__rowid is reserved for an auto-generated primary key".into(),
                ));
            }
            let index = find_column(schema, "", name)? as usize;
            if provided[index] {
                return Err(SqlError::Constraint(format!(
                    "duplicate column in INSERT: {name}"
                )));
            }
            values[index] = sql_to_col(schema.columns[index].ty, value)?;
            provided[index] = true;
        }
    }
    for (index, column) in schema.columns.iter().enumerate() {
        if !provided[index]
            && !hidden(index)
            && let Some(default) = &column.default
        {
            values[index] = eval_default(column.ty, default)?;
        }
    }
    if let Some(index) = auto_pk {
        values[index] = ColValue::I64(next_auto_rowid());
    }
    Ok(values)
}
fn eval_default(ty: ColType, default: &ColDefault) -> Result<ColValue, SqlError> {
    Ok(match default {
        ColDefault::Lit(value) => value.clone(),
        ColDefault::Now => ColValue::I64(now_micros()),
        ColDefault::UuidGenV4 if ty == ColType::Uuid => ColValue::Bytes(uuid_v4_bytes()),
        ColDefault::UuidGenV4 => {
            return Err(SqlError::TypeConversion(
                "uuid_generate_v4() default requires a UUID column".into(),
            ));
        }
        ColDefault::Serial => ColValue::I64(next_auto_rowid()),
    })
}

fn next_auto_rowid() -> i64 {
    static NEXT: AtomicI64 = AtomicI64::new(0);
    let now = now_micros();
    match NEXT.try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |current| {
        if current == 0 {
            Some(now)
        } else {
            current.checked_add(1)
        }
    }) {
        Ok(0) => now,
        Ok(previous) => previous.saturating_add(1),
        Err(_) => now,
    }
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_micros() as i64)
        .unwrap_or(0)
}

fn uuid_v4_bytes() -> Vec<u8> {
    static COUNTER: AtomicI64 = AtomicI64::new(0);
    let time = now_micros() as u64;
    let counter = COUNTER.fetch_add(1, AtomicOrdering::Relaxed) as u64;
    let mix = counter.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut bytes = [0u8; 16];
    bytes[0..4].copy_from_slice(&(time as u32).to_le_bytes());
    bytes[4..8].copy_from_slice(&((time >> 32) as u32).to_le_bytes());
    bytes[8..12].copy_from_slice(&(mix as u32).to_le_bytes());
    bytes[12..16].copy_from_slice(&counter.to_le_bytes());
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes.to_vec()
}

fn build_update_sets(
    schema: &TableSchema,
    table: &str,
    sets: Vec<(String, parser::SqlValue)>,
) -> Result<Vec<(u16, SetVal)>, SqlError> {
    let mut output = Vec::with_capacity(sets.len());
    for (name, value) in sets {
        let index = find_column(schema, table, &name)?;
        if output.iter().any(|(existing, _)| *existing == index) {
            return Err(SqlError::Constraint(format!(
                "duplicate column in UPDATE: {name}"
            )));
        }
        if index == schema.pk_col {
            if let parser::SqlValue::ColRef(reference) = &value
                && reference.eq_ignore_ascii_case(&name)
            {
                continue;
            }
            return Err(SqlError::Constraint(
                "cannot UPDATE PRIMARY KEY column".into(),
            ));
        }
        let set = match value {
            parser::SqlValue::ColRef(reference) => {
                SetVal::Expr(RowExpr::Col(find_column(schema, table, &reference)?))
            }
            parser::SqlValue::Expr(expression) => {
                SetVal::Expr(scalar_to_row_expr(schema, table, &expression)?)
            }
            other => {
                let value = sql_to_col(schema.columns[index as usize].ty, &other)?;
                if value == ColValue::Null && !schema.columns[index as usize].nullable {
                    return Err(SqlError::Constraint(format!("column '{name}' is NOT NULL")));
                }
                SetVal::Val(value)
            }
        };
        output.push((index, set));
    }
    Ok(output)
}

fn scalar_to_row_expr(
    schema: &TableSchema,
    table: &str,
    expression: &ScalarExpr,
) -> Result<RowExpr, SqlError> {
    Ok(match expression {
        ScalarExpr::Col(name) => RowExpr::Col(find_column(schema, table, name)?),
        ScalarExpr::Lit(value) => RowExpr::Lit(match value {
            parser::SqlValue::Null => ColValue::Null,
            parser::SqlValue::Int(value) => ColValue::I64(*value),
            parser::SqlValue::Float(value) => ColValue::F64(*value),
            parser::SqlValue::Str(value) => ColValue::Bytes(value.clone()),
            other => {
                return Err(SqlError::Unsupported(format!(
                    "unsupported UPDATE expression literal: {other:?}"
                )));
            }
        }),
        ScalarExpr::Not(inner) => RowExpr::Not(Box::new(scalar_to_row_expr(schema, table, inner)?)),
        ScalarExpr::Bin { op, l, r } => RowExpr::Bin {
            op: match op {
                parser::ArithOp::Add => RowArith::Add,
                parser::ArithOp::Sub => RowArith::Sub,
                parser::ArithOp::Mul => RowArith::Mul,
                parser::ArithOp::Div => RowArith::Div,
            },
            l: Box::new(scalar_to_row_expr(schema, table, l)?),
            r: Box::new(scalar_to_row_expr(schema, table, r)?),
        },
        ScalarExpr::JsonGet { .. } => {
            return Err(SqlError::Unsupported(
                "JSON field expressions in UPDATE are not supported".into(),
            ));
        }
    })
}

fn reject_global_unique_writes(schema: &TableSchema, operation: &str) -> Result<(), SqlError> {
    if schema
        .indexes
        .iter()
        .any(|index| index.unique && index.global)
    {
        Err(SqlError::Unsupported(format!(
            "{operation} into a GLOBAL UNIQUE table is not supported by the embedded executor"
        )))
    } else {
        Ok(())
    }
}

fn validate_pred(schema: &TableSchema, table: &str, pred: &Pred<Cond>) -> Result<(), SqlError> {
    match pred {
        Pred::Leaf(cond) => {
            let index = find_column(schema, table, &cond.col)? as usize;
            if cond.op == CmpOp::JsonExists {
                return Err(SqlError::Unsupported(
                    "JSON EXISTS predicates are not supported".into(),
                ));
            }
            if matches!(
                cond.val,
                parser::SqlValue::Subquery(_)
                    | parser::SqlValue::ColRef(_)
                    | parser::SqlValue::Expr(_)
                    | parser::SqlValue::Param(_)
            ) {
                return Err(SqlError::Unsupported(
                    "subqueries and column-to-column predicates are not supported".into(),
                ));
            }
            if !matches!(cond.val, parser::SqlValue::Null) {
                sql_to_col(schema.columns[index].ty, &cond.val)?;
            }
            for value in &cond.set {
                sql_to_col(schema.columns[index].ty, value)?;
            }
            Ok(())
        }
        Pred::And(children) | Pred::Or(children) => {
            for child in children {
                validate_pred(schema, table, child)?;
            }
            Ok(())
        }
        Pred::Not(inner) => validate_pred(schema, table, inner),
    }
}

fn eval_pred(schema: &TableSchema, table: &str, values: &[ColValue], pred: &Pred<Cond>) -> bool {
    eval_pred_nullable(schema, table, values, pred) == Some(true)
}

fn eval_pred_nullable(
    schema: &TableSchema,
    table: &str,
    values: &[ColValue],
    pred: &Pred<Cond>,
) -> Option<bool> {
    match pred {
        Pred::Leaf(cond) => eval_cond(schema, table, values, cond),
        Pred::And(children) => {
            let mut unknown = false;
            for child in children {
                match eval_pred_nullable(schema, table, values, child) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            if unknown { None } else { Some(true) }
        }
        Pred::Or(children) => {
            let mut unknown = false;
            for child in children {
                match eval_pred_nullable(schema, table, values, child) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            if unknown { None } else { Some(false) }
        }
        Pred::Not(inner) => eval_pred_nullable(schema, table, values, inner).map(|value| !value),
    }
}

fn eval_cond(schema: &TableSchema, table: &str, values: &[ColValue], cond: &Cond) -> Option<bool> {
    let index = find_column(schema, table, &cond.col).ok()? as usize;
    let value = values.get(index)?;
    if cond.is_null_check {
        return Some(match cond.op {
            CmpOp::Eq => *value == ColValue::Null,
            CmpOp::Ne => *value != ColValue::Null,
            _ => false,
        });
    }
    if cond.op == CmpOp::In {
        if *value == ColValue::Null {
            return None;
        }
        let mut matched = false;
        let mut has_null = false;
        for literal in &cond.set {
            if matches!(literal, parser::SqlValue::Null) {
                has_null = true;
                continue;
            }
            let literal = sql_to_col(schema.columns[index].ty, literal).ok()?;
            if compare_col(value, &literal) == Some(Ordering::Equal) {
                matched = true;
                break;
            }
        }
        return Some(matched).filter(|matched| *matched || !has_null);
    }
    if matches!(cond.val, parser::SqlValue::Null) || *value == ColValue::Null {
        return None;
    }
    let literal = sql_to_col(schema.columns[index].ty, &cond.val).ok()?;
    let ordering = compare_col(value, &literal)?;
    Some(match cond.op {
        CmpOp::Eq => ordering == Ordering::Equal,
        CmpOp::Ne => ordering != Ordering::Equal,
        CmpOp::Gt => ordering == Ordering::Greater,
        CmpOp::Ge => ordering != Ordering::Less,
        CmpOp::Lt => ordering == Ordering::Less,
        CmpOp::Le => ordering != Ordering::Greater,
        CmpOp::In => false,
        CmpOp::JsonExists => return None,
    })
}

fn extract_pk_equality(
    schema: &TableSchema,
    table: &str,
    pred: &Pred<Cond>,
) -> Result<Option<Vec<u8>>, SqlError> {
    match pred {
        Pred::Leaf(cond) => {
            if cond.op != CmpOp::Eq || find_column(schema, table, &cond.col)? != schema.pk_col {
                return Ok(None);
            }
            if matches!(cond.val, parser::SqlValue::Null) {
                return Ok(None);
            }
            let column = &schema.columns[schema.pk_col as usize];
            let value = sql_to_col(column.ty, &cond.val)?;
            primary_key_bytes_for_value(column.ty, &value).map(Some)
        }
        Pred::And(children) => {
            let mut found: Option<Vec<u8>> = None;
            for child in children {
                if let Some(pk) = extract_pk_equality(schema, table, child)? {
                    if let Some(existing) = &found
                        && existing != &pk
                    {
                        return Ok(None);
                    }
                    found = Some(pk);
                }
            }
            Ok(found)
        }
        Pred::Or(_) | Pred::Not(_) => Ok(None),
    }
}
fn distinct_col_key(value: &ColValue) -> String {
    match value {
        ColValue::F64(value) if *value == 0.0 => "f64:0".into(),
        ColValue::F64(value) if value.is_nan() => "f64:NaN".into(),
        _ => format!("{value:?}"),
    }
}

fn compare_col(left: &ColValue, right: &ColValue) -> Option<Ordering> {
    match (left, right) {
        (ColValue::Null, ColValue::Null) => Some(Ordering::Equal),
        (ColValue::Null, _) => Some(Ordering::Less),
        (_, ColValue::Null) => Some(Ordering::Greater),
        (ColValue::I64(left), ColValue::I64(right)) => Some(left.cmp(right)),
        (ColValue::I64(left), ColValue::F64(right)) => (*left as f64).partial_cmp(right),
        (ColValue::F64(left), ColValue::I64(right)) => left.partial_cmp(&(*right as f64)),
        (ColValue::F64(left), ColValue::F64(right)) => left.partial_cmp(right),
        (ColValue::Bytes(left), ColValue::Bytes(right)) => Some(left.cmp(right)),
        (ColValue::Decimal(left, left_scale), ColValue::Decimal(right, right_scale)) => {
            let scale = (*left_scale).max(*right_scale);
            let left = left.checked_mul(pow10_i128(scale.checked_sub(*left_scale)?)?)?;
            let right = right.checked_mul(pow10_i128(scale.checked_sub(*right_scale)?)?)?;
            Some(left.cmp(&right))
        }
        (ColValue::Decimal(value, scale), ColValue::I64(other)) => {
            let other = (*other as i128).checked_mul(pow10_i128(*scale)?)?;
            Some(value.cmp(&other))
        }
        (ColValue::I64(other), ColValue::Decimal(value, scale)) => {
            let other = (*other as i128).checked_mul(pow10_i128(*scale)?)?;
            Some(other.cmp(value))
        }
        (ColValue::Decimal(value, scale), ColValue::F64(other)) => {
            (*value as f64 / 10f64.powi(i32::from(*scale))).partial_cmp(other)
        }
        (ColValue::F64(other), ColValue::Decimal(value, scale)) => {
            other.partial_cmp(&(*value as f64 / 10f64.powi(i32::from(*scale))))
        }
        _ => None,
    }
}

fn compare_public(left: &SqlValue, right: &SqlValue) -> Ordering {
    match (left, right) {
        (SqlValue::Null, SqlValue::Null) => Ordering::Equal,
        (SqlValue::Null, _) => Ordering::Less,
        (_, SqlValue::Null) => Ordering::Greater,
        (SqlValue::Bool(left), SqlValue::Bool(right)) => left.cmp(right),
        (SqlValue::Int(left), SqlValue::Int(right)) => left.cmp(right),
        (SqlValue::Int(left), SqlValue::Float(right)) => (*left as f64).total_cmp(right),
        (SqlValue::Float(left), SqlValue::Int(right)) => left.total_cmp(&(*right as f64)),
        (SqlValue::Float(left), SqlValue::Float(right)) => left.total_cmp(right),
        (
            SqlValue::Decimal {
                value: left,
                scale: left_scale,
            },
            SqlValue::Decimal {
                value: right,
                scale: right_scale,
            },
        ) => {
            let scale = (*left_scale).max(*right_scale);
            let left_factor = pow10_i128(scale.saturating_sub(*left_scale)).unwrap_or(1);
            let right_factor = pow10_i128(scale.saturating_sub(*right_scale)).unwrap_or(1);
            let left = left.checked_mul(left_factor).unwrap_or(*left);
            let right = right.checked_mul(right_factor).unwrap_or(*right);
            left.cmp(&right)
        }
        (SqlValue::Str(left), SqlValue::Str(right)) => left.cmp(right),
        (SqlValue::Bytes(left), SqlValue::Bytes(right))
        | (SqlValue::Json(left), SqlValue::Json(right)) => left.cmp(right),
        (SqlValue::Date(left), SqlValue::Date(right)) => left.cmp(right),
        (SqlValue::Time(left), SqlValue::Time(right))
        | (SqlValue::Timestamp(left), SqlValue::Timestamp(right)) => left.cmp(right),
        (SqlValue::Uuid(left), SqlValue::Uuid(right)) => left.cmp(right),
        _ => Ordering::Equal,
    }
}

fn col_to_public(ty: ColType, value: &ColValue) -> Result<SqlValue, SqlError> {
    Ok(match (ty, value) {
        (_, ColValue::Null) => SqlValue::Null,
        (ColType::Bool, ColValue::I64(value)) => SqlValue::Bool(*value != 0),
        (ColType::I64, ColValue::I64(value)) => SqlValue::Int(*value),
        (ColType::F64, ColValue::F64(value)) => SqlValue::Float(*value),
        (ColType::Decimal { .. }, ColValue::Decimal(value, scale)) => SqlValue::Decimal {
            value: *value,
            scale: *scale,
        },
        (ColType::Str, ColValue::Bytes(value)) => SqlValue::Str(
            String::from_utf8(value.clone())
                .map_err(|_| SqlError::TypeConversion("stored text is not valid UTF-8".into()))?,
        ),
        (ColType::Bytes | ColType::Json, ColValue::Bytes(value)) => {
            if ty == ColType::Json {
                SqlValue::Json(value.clone())
            } else {
                SqlValue::Bytes(value.clone())
            }
        }
        (ColType::Date, ColValue::I64(value)) => {
            let days = value
                .checked_div(86_400_000_000)
                .and_then(|days| i32::try_from(days).ok())
                .ok_or_else(|| SqlError::TypeConversion("stored DATE is out of range".into()))?;
            SqlValue::Date(days)
        }
        (ColType::Time | ColType::Timestamp, ColValue::I64(value)) => {
            if ty == ColType::Time {
                SqlValue::Time(*value)
            } else {
                SqlValue::Timestamp(*value)
            }
        }
        (ColType::Uuid, ColValue::Bytes(value)) => {
            let bytes: [u8; 16] = value
                .as_slice()
                .try_into()
                .map_err(|_| SqlError::TypeConversion("stored UUID must be 16 bytes".into()))?;
            SqlValue::Uuid(bytes)
        }
        _ => {
            return Err(SqlError::TypeConversion(format!(
                "stored value {value:?} does not match {ty:?}"
            )));
        }
    })
}

fn sql_to_col(ty: ColType, value: &parser::SqlValue) -> Result<ColValue, SqlError> {
    Ok(match (ty, value) {
        (_, parser::SqlValue::Null) => ColValue::Null,
        (_, parser::SqlValue::Now) => {
            let micros = now_micros();
            match ty {
                ColType::I64 | ColType::Date | ColType::Time | ColType::Timestamp => {
                    ColValue::I64(micros)
                }
                ColType::Str | ColType::Json => ColValue::Bytes(micros.to_string().into_bytes()),
                _ => {
                    return Err(SqlError::TypeConversion(format!(
                        "NOW() is not assignable to {ty:?}"
                    )));
                }
            }
        }
        (ColType::I64, parser::SqlValue::Int(value)) => ColValue::I64(*value),
        (ColType::I64, parser::SqlValue::Str(value)) => ColValue::I64(
            text(value)?
                .trim()
                .parse::<i64>()
                .map_err(|_| SqlError::TypeConversion("invalid integer text".into()))?,
        ),
        (ColType::F64, parser::SqlValue::Int(value)) => ColValue::F64(*value as f64),
        (ColType::F64, parser::SqlValue::Float(value)) => ColValue::F64(*value),
        (ColType::F64, parser::SqlValue::Str(value)) => ColValue::F64(
            text(value)?
                .trim()
                .parse::<f64>()
                .map_err(|_| SqlError::TypeConversion("invalid float text".into()))?,
        ),
        (ColType::Str | ColType::Bytes | ColType::Json, parser::SqlValue::Str(value)) => {
            ColValue::Bytes(value.clone())
        }
        (ColType::Bool, parser::SqlValue::Int(value)) => ColValue::I64(i64::from(*value != 0)),
        (ColType::Bool, parser::SqlValue::Str(value)) => {
            let value = text(value)?.trim().to_ascii_lowercase();
            let value = match value.as_str() {
                "1" | "true" | "t" | "yes" | "y" => 1,
                "0" | "false" | "f" | "no" | "n" | "" => 0,
                _ => return Err(SqlError::TypeConversion("invalid boolean text".into())),
            };
            ColValue::I64(value)
        }
        (ColType::Date, parser::SqlValue::Int(value)) => ColValue::I64(*value),
        (ColType::Date, parser::SqlValue::Str(value)) => ColValue::I64(
            parse_date(text(value)?)
                .ok_or_else(|| SqlError::TypeConversion("invalid DATE literal".into()))?,
        ),
        (ColType::Time, parser::SqlValue::Int(value)) => ColValue::I64(*value),
        (ColType::Time, parser::SqlValue::Str(value)) => ColValue::I64(
            parse_time(text(value)?)
                .ok_or_else(|| SqlError::TypeConversion("invalid TIME literal".into()))?,
        ),
        (ColType::Timestamp, parser::SqlValue::Int(value)) => ColValue::I64(*value),
        (ColType::Timestamp, parser::SqlValue::Str(value)) => ColValue::I64(
            parse_timestamp(text(value)?)
                .ok_or_else(|| SqlError::TypeConversion("invalid TIMESTAMP literal".into()))?,
        ),
        (ColType::Decimal { scale, .. }, parser::SqlValue::Int(value)) => {
            let value = (*value as i128)
                .checked_mul(
                    pow10_i128(scale)
                        .ok_or_else(|| SqlError::TypeConversion("DECIMAL scale overflow".into()))?,
                )
                .ok_or_else(|| SqlError::TypeConversion("DECIMAL overflow".into()))?;
            ColValue::Decimal(value, scale)
        }
        (ColType::Decimal { scale, .. }, parser::SqlValue::Float(value)) => ColValue::Decimal(
            parse_decimal(&value.to_string(), scale)
                .ok_or_else(|| SqlError::TypeConversion("invalid DECIMAL value".into()))?,
            scale,
        ),
        (ColType::Decimal { scale, .. }, parser::SqlValue::Str(value)) => ColValue::Decimal(
            parse_decimal(text(value)?, scale)
                .ok_or_else(|| SqlError::TypeConversion("invalid DECIMAL literal".into()))?,
            scale,
        ),
        (ColType::Uuid, parser::SqlValue::Str(value)) => ColValue::Bytes(
            parse_uuid(text(value)?)
                .ok_or_else(|| SqlError::TypeConversion("invalid UUID literal".into()))?,
        ),
        _ => {
            return Err(SqlError::TypeConversion(format!(
                "{value:?} is not assignable to {ty:?}"
            )));
        }
    })
}

fn text(bytes: &[u8]) -> Result<&str, SqlError> {
    std::str::from_utf8(bytes)
        .map_err(|_| SqlError::TypeConversion("value is not valid UTF-8".into()))
}

fn pow10_i128(power: u8) -> Option<i128> {
    let mut value = 1i128;
    for _ in 0..power {
        value = value.checked_mul(10)?;
    }
    Some(value)
}

fn parse_decimal(value: &str, scale: u8) -> Option<i128> {
    let value = value.trim();
    let (negative, value) = if let Some(value) = value.strip_prefix('-') {
        (true, value)
    } else {
        (false, value.strip_prefix('+').unwrap_or(value))
    };
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    if fraction.len() > scale as usize {
        return None;
    }
    let mut digits = whole.to_string();
    digits.push_str(fraction);
    for _ in fraction.len()..scale as usize {
        digits.push('0');
    }
    let mut parsed = digits.parse::<i128>().ok()?;
    if negative {
        parsed = parsed.checked_neg()?;
    }
    Some(parsed)
}

fn format_decimal(value: i128, scale: u8) -> String {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    if digits.len() <= scale as usize {
        let mut padded = String::from("0.");
        for _ in digits.len()..scale as usize {
            padded.push('0');
        }
        padded.push_str(&digits);
        if negative {
            format!("-{padded}")
        } else {
            padded
        }
    } else if scale == 0 {
        if negative {
            format!("-{digits}")
        } else {
            digits
        }
    } else {
        let point = digits.len() - scale as usize;
        let mut output = String::new();
        if negative {
            output.push('-');
        }
        output.push_str(&digits[..point]);
        output.push('.');
        output.push_str(&digits[point..]);
        output
    }
}

fn parse_uuid(value: &str) -> Option<Vec<u8>> {
    let hex: String = value
        .chars()
        .filter(|character| *character != '-')
        .collect();
    if hex.len() != 32 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut output = Vec::with_capacity(16);
    for index in (0..32).step_by(2) {
        output.push(u8::from_str_radix(&hex[index..index + 2], 16).ok()?);
    }
    Some(output)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}
fn parse_date(value: &str) -> Option<i64> {
    let (year, month, day) = parse_date_parts(value)?;
    Some(i64::from(days_from_civil(year, month, day)?).saturating_mul(86_400_000_000))
}

fn parse_time(value: &str) -> Option<i64> {
    let (hour, minute, second, micros) = parse_time_parts(value)?;
    Some(
        i64::from(hour)
            .saturating_mul(3_600_000_000)
            .saturating_add(i64::from(minute).saturating_mul(60_000_000))
            .saturating_add(i64::from(second).saturating_mul(1_000_000))
            .saturating_add(i64::from(micros)),
    )
}

fn parse_timestamp(value: &str) -> Option<i64> {
    let value = value.trim();
    let (date, time) = match value.split_once([' ', 'T']) {
        Some((date, time)) => (date, Some(time)),
        None => (value, None),
    };
    let mut output = parse_date(date)?;
    if let Some(time) = time {
        output = output.saturating_add(parse_time(time)?);
    }
    Some(output)
}

fn parse_date_parts(value: &str) -> Option<(i32, u32, u32)> {
    let bytes = value.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let year = value.get(0..4)?.parse::<i32>().ok()?;
    let month = value.get(5..7)?.parse::<u32>().ok()?;
    let day = value.get(8..10)?.parse::<u32>().ok()?;
    if !(1..=12).contains(&month) {
        return None;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if day == 0 || day > days {
        return None;
    }
    Some((year, month, day))
}

fn parse_time_parts(value: &str) -> Option<(u32, u32, u32, u32)> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    let mut parts = whole.split(':');
    let hour = parts.next()?.parse::<u32>().ok()?;
    let minute = parts.next()?.parse::<u32>().ok()?;
    let second = parts.next()?.parse::<u32>().ok()?;
    if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    if fraction.len() > 6 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let micros = if fraction.is_empty() {
        0
    } else {
        fraction.parse::<u32>().ok()? * 10u32.pow(6 - fraction.len() as u32)
    };
    Some((hour, minute, second, micros))
}

fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i32> {
    let year = year - i32::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let adjusted_month = i32::try_from(month).ok()? + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * adjusted_month + 2) / 5 + i32::try_from(day).ok()? - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EmbeddedOptions, NexusDb};

    fn open_session(shards: usize) -> (tempfile::TempDir, NexusDb, SqlSession) {
        let temp = tempfile::tempdir().unwrap();
        let mut options = EmbeddedOptions::new(temp.path());
        options.num_shards = shards;
        let db = NexusDb::open(options).unwrap();
        let app = db.create_database("app").unwrap();
        drop(app);
        let session = db.sql("app").unwrap();
        (temp, db, session)
    }

    #[test]
    fn embedded_sql_crud_projection_params_and_pk_lookup() {
        let (_temp, db, mut sql) = open_session(2);
        sql.execute(
            "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, score DOUBLE)",
            &[],
        )
        .unwrap();
        let inserted = sql
            .execute(
                "INSERT INTO users (id, name, score) VALUES (?, ?, ?), (3, 'c', 30)",
                &[
                    SqlValue::Int(1),
                    SqlValue::Str("alice".into()),
                    SqlValue::Float(10.0),
                ],
            )
            .unwrap();
        assert_eq!(
            inserted.affected, 2,
            "one parameterized row and one literal row"
        );
        sql.execute(
            "INSERT INTO users (id, name, score) VALUES (2, 'bob', 20)",
            &[],
        )
        .unwrap();

        let result = sql.query(
            "SELECT name AS n, score FROM users WHERE (id = $1 OR id = 2) AND NOT name = 'c' ORDER BY score DESC LIMIT $2 OFFSET $3",
            &[SqlValue::Int(1), SqlValue::Int(1), SqlValue::Int(0)],
        ).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].get::<String>("n").unwrap(), "bob");
        assert_eq!(result.rows[0].get::<f64>("score").unwrap(), 20.0);

        let point = sql
            .query("SELECT name FROM users WHERE id = $1", &[SqlValue::Int(3)])
            .unwrap();
        assert_eq!(point.rows[0].get::<String>("name").unwrap(), "c");

        assert_eq!(
            sql.execute(
                "UPDATE users SET score = score + 5 WHERE id = $1",
                &[SqlValue::Int(1)]
            )
            .unwrap()
            .affected,
            1
        );
        let updated = sql
            .query("SELECT score FROM users WHERE id = 1", &[])
            .unwrap();
        assert_eq!(updated.rows[0].get::<f64>("score").unwrap(), 15.0);
        assert_eq!(
            sql.execute("DELETE FROM users WHERE id = 2", &[])
                .unwrap()
                .affected,
            1
        );

        let description = sql.query("DESCRIBE users", &[]).unwrap();
        assert_eq!(description.rows.len(), 3);
        assert_eq!(description.rows[0].get::<String>("Field").unwrap(), "id");
        sql.execute("DROP TABLE users", &[]).unwrap();
        assert!(matches!(
            sql.query("SELECT * FROM users", &[]),
            Err(SqlError::TableNotFound(_))
        ));
        drop(sql);
        db.close().unwrap();
    }

    #[test]
    fn embedded_sql_transactions_overlay_savepoints_and_rollback() {
        let (_temp, db, mut sql) = open_session(3);
        sql.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)", &[])
            .unwrap();
        sql.execute("INSERT INTO t (id, v) VALUES (1, 10)", &[])
            .unwrap();
        sql.begin().unwrap();
        sql.execute("INSERT INTO t (id, v) VALUES (2, 20)", &[])
            .unwrap();
        assert_eq!(
            sql.query("SELECT id FROM t ORDER BY id", &[])
                .unwrap()
                .rows
                .len(),
            2
        );
        sql.savepoint("s").unwrap();
        sql.execute("UPDATE t SET v = v + 1 WHERE id = 2", &[])
            .unwrap();
        assert_eq!(
            sql.query("SELECT v FROM t WHERE id = 2", &[]).unwrap().rows[0]
                .get::<i64>("v")
                .unwrap(),
            21
        );
        sql.rollback_to("s").unwrap();
        assert_eq!(
            sql.query("SELECT v FROM t WHERE id = 2", &[]).unwrap().rows[0]
                .get::<i64>("v")
                .unwrap(),
            20
        );
        sql.release_savepoint("s").unwrap();
        sql.commit().unwrap();
        assert_eq!(
            sql.query("SELECT v FROM t WHERE id = 2", &[]).unwrap().rows[0]
                .get::<i64>("v")
                .unwrap(),
            20
        );

        sql.begin().unwrap();
        sql.execute("DELETE FROM t WHERE id = 1", &[]).unwrap();
        assert!(
            sql.query("SELECT * FROM t WHERE id = 1", &[])
                .unwrap()
                .rows
                .is_empty()
        );
        sql.rollback().unwrap();
        assert_eq!(
            sql.query("SELECT * FROM t WHERE id = 1", &[])
                .unwrap()
                .rows
                .len(),
            1
        );

        sql.begin_with(TxnIso::ReadCommitted, true).unwrap();
        assert!(matches!(
            sql.execute("INSERT INTO t (id, v) VALUES (3, 30)", &[]),
            Err(SqlError::Transaction(_))
        ));
        sql.rollback().unwrap();
        drop(sql);
        db.close().unwrap();
    }

    #[test]
    fn embedded_sql_errors_are_explicit() {
        let (_temp, db, mut sql) = open_session(1);
        sql.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)", &[])
            .unwrap();
        assert!(matches!(
            sql.query("SELECT * FROM t WHERE missing = 1", &[]),
            Err(SqlError::ColumnNotFound(_))
        ));
        assert!(matches!(
            sql.query("SELECT * FROM t WHERE id = ?", &[]),
            Err(SqlError::Bind(_))
        ));
        assert!(matches!(
            sql.query("SELECT 1; SELECT 2", &[]),
            Err(SqlError::Parse(_))
        ));
        assert!(matches!(
            sql.query("SELECT v FROM t GROUP BY v", &[]),
            Err(SqlError::Unsupported(_))
        ));
        sql.begin().unwrap();
        assert!(matches!(sql.begin(), Err(SqlError::Transaction(_))));
        assert!(matches!(
            sql.execute("CREATE TABLE x (id INT PRIMARY KEY)", &[]),
            Err(SqlError::Transaction(_))
        ));
        sql.rollback().unwrap();
        drop(sql);
        db.close().unwrap();
    }
}
