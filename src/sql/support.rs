use super::*;

pub(super) struct CountProjection {
    pub(super) column_index: Option<usize>,
    pub(super) name: String,
    pub(super) distinct: bool,
}

impl CountProjection {
    pub(super) fn new(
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

pub(super) struct SelectPagination {
    pub(super) limit: Option<u32>,
    pub(super) offset: Option<u32>,
}

pub(super) struct StoredRow {
    pub(super) pk: Vec<u8>,
    pub(super) values: Vec<ColValue>,
}

pub(super) struct ProjectedRow {
    pub(super) source: StoredRow,
    pub(super) values: Vec<SqlValue>,
}

pub(super) enum OrderKey {
    Output(usize),
    Source(usize),
}

pub(super) fn resolve_order_keys(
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

pub(super) fn ensure_query_statement(stmt: &SqlStmt) -> Result<(), SqlError> {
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

pub(super) fn parse_bound_statement(sql: &str, params: &[SqlValue]) -> Result<SqlStmt, SqlError> {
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

pub(super) fn param_to_parser(value: &SqlValue) -> Result<parser::SqlValue, SqlError> {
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

pub(super) fn validate_savepoint_name(name: &str) -> Result<(), SqlError> {
    if name.is_empty() {
        Err(SqlError::Transaction(
            "savepoint name must not be empty".into(),
        ))
    } else {
        Ok(())
    }
}

pub(super) fn map_shard_error(error: ShardError) -> SqlError {
    match error {
        ShardError::TableNotFound { table, .. } => SqlError::TableNotFound(table),
        other => SqlError::Storage(other.to_string()),
    }
}

pub(super) fn map_batch_error(message: String) -> SqlError {
    if message.contains("duplicate key on unique") || message.contains("duplicate primary key") {
        SqlError::Constraint(message)
    } else {
        SqlError::Storage(message)
    }
}

pub(super) fn row_storage_error(error: storage::row::RowError) -> SqlError {
    match error {
        storage::row::RowError::NullViolation(_) => SqlError::Constraint(error.to_string()),
        _ => SqlError::Storage(error.to_string()),
    }
}

pub(super) fn check_batch_results(
    results: &[BatchResult],
    operation: &str,
) -> Result<(), SqlError> {
    for result in results {
        if let BatchResult::Error(message) = result {
            return Err(SqlError::Storage(format!("{operation}: {message}")));
        }
    }
    Ok(())
}

pub(super) fn ensure_insert_results(
    results: &[BatchResult],
    expected: usize,
) -> Result<(), SqlError> {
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

pub(super) fn ensure_put_results(results: &[BatchResult], expected: usize) -> Result<(), SqlError> {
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

pub(super) fn count_mutation_results(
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

pub(super) fn ensure_unit_results(
    results: Vec<BatchResult>,
    operation: &str,
) -> Result<(), SqlError> {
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
