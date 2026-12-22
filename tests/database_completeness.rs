//! 数据库完备性回归：约束、事务/savepoint、类型往返、ORM/SQL 一致性与重开持久化.

mod common;

use common::open_sql_fixture;
use nexusdb::orm::{
    FieldState, FromRow, Model, Row, SqlError, SqlSession, SqlValue, ToActiveModel, raw_query,
    raw_query_one, raw_query_opt, transaction,
};
use nexusdb::{EmbeddedIoBackend, EmbeddedOptions, NexusDb};

fn ids(rows: &[Row]) -> Vec<i64> {
    rows.iter().map(|row| row.get("id").expect("id")).collect()
}

fn count(session: &mut SqlSession, table: &str) -> i64 {
    session
        .query(&format!("SELECT COUNT(*) AS total FROM {table}"), &[])
        .unwrap()
        .rows[0]
        .get("total")
        .unwrap()
}

#[derive(Debug, Clone, PartialEq, Model)]
#[model(table = "accounts")]
struct Account {
    #[model(primary_key)]
    id: i64,
    #[model(unique)]
    email: String,
    name: String,
    balance: f64,
    active: bool,
    note: Option<String>,
}

impl FromRow for Account {
    fn from_row(row: &Row) -> Result<Self, SqlError> {
        Ok(Self {
            id: row.get("id")?,
            email: row.get("email")?,
            name: row.get("name")?,
            balance: row.get("balance")?,
            active: row.get("active")?,
            note: row.get("note")?,
        })
    }
}

fn active_account(
    id: i64,
    email: &str,
    name: &str,
    balance: f64,
    active: bool,
    note: FieldState<Option<String>>,
) -> AccountActiveModel {
    AccountActiveModel {
        id: FieldState::Set(id),
        email: FieldState::Set(email.to_owned()),
        name: FieldState::Set(name.to_owned()),
        balance: FieldState::Set(balance),
        active: FieldState::Set(active),
        note,
    }
}

#[path = "database_completeness/lifecycle.rs"]
mod lifecycle;
#[path = "database_completeness/orm_sql.rs"]
mod orm_sql;
#[path = "database_completeness/types.rs"]
mod types;
