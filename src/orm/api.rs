// ORM 事务与 raw SQL 辅助（从 orm.rs 拆出）。
use super::*;

/// Run a closure in a transaction, rolling back on closure or commit failure.
/// Nested transactions should use explicit savepoints instead.
pub fn transaction<T, F>(db: &mut SqlSession, operation: F) -> Result<T, SqlError>
where
    F: FnOnce(&mut SqlSession) -> Result<T, SqlError>,
{
    db.begin()?;
    match operation(db) {
        Ok(value) => match db.commit() {
            Ok(()) => Ok(value),
            Err(error) => Err(rollback_after_error(db, error)),
        },
        Err(error) => Err(rollback_after_error(db, error)),
    }
}

fn rollback_after_error(db: &mut SqlSession, error: SqlError) -> SqlError {
    match db.rollback() {
        Ok(()) => error,
        Err(rollback_error) => {
            SqlError::Transaction(format!("{error}; rollback also failed: {rollback_error}"))
        }
    }
}

/// Raw SQL escape hatches. SQL and placeholder style pass through unchanged.
pub fn raw_query<T: FromRow>(
    db: &mut SqlSession,
    sql: &str,
    params: &[SqlValue],
) -> Result<Vec<T>, SqlError> {
    db.query_as(sql, params)
}

pub fn raw_query_one<T: FromRow>(
    db: &mut SqlSession,
    sql: &str,
    params: &[SqlValue],
) -> Result<T, SqlError> {
    db.query_one(sql, params)
}

pub fn raw_query_opt<T: FromRow>(
    db: &mut SqlSession,
    sql: &str,
    params: &[SqlValue],
) -> Result<Option<T>, SqlError> {
    db.query_opt(sql, params)
}

pub fn raw_query_result(
    db: &mut SqlSession,
    sql: &str,
    params: &[SqlValue],
) -> Result<QueryResult, SqlError> {
    db.query(sql, params)
}

pub fn raw_execute(
    db: &mut SqlSession,
    sql: &str,
    params: &[SqlValue],
) -> Result<ExecResult, SqlError> {
    db.execute(sql, params)
}
