use nexusdb::EmbeddedIoBackend;
use nexusdb::orm::{FromRow, Row};
use nexusdb::sql::{ExecResult, SqlError, SqlOutput, SqlValue};

mod common;

use common::{assert_sql_error_without_panic, create_users, ids, insert_user, open_sql_fixture};

#[derive(Debug, Clone, PartialEq)]
struct User {
    id: i64,
    name: String,
    nickname: Option<String>,
    active: bool,
    score: Option<f64>,
}

impl FromRow for User {
    fn from_row(row: &Row) -> Result<Self, SqlError> {
        Ok(Self {
            id: row.get("id")?,
            name: row.get("name")?,
            nickname: row.get("nickname")?,
            active: row.get("active")?,
            score: row.get("score")?,
        })
    }
}

#[path = "embedded_sql/basic_crud.rs"]
mod basic_crud;
#[path = "embedded_sql/query_and_errors.rs"]
mod query_and_errors;
#[path = "embedded_sql/schema_and_misc.rs"]
mod schema_and_misc;
#[path = "embedded_sql/transactions.rs"]
mod transactions;
