//! Lightweight SeaORM-style facade over the embedded SQL session.
//!
//! Model is both a trait and a derive macro. The derive reads model(table=...)
//! on a struct and primary_key, unique, and auto_increment on its fields. It
//! generates typed column constants such as User::ID, a UserActiveModel struct,
//! and conversions. Implement FromRow by hand.
//!
//! Example:
//!
//! ```no_run
//! use nexusdb::orm::{FieldState, FromRow, Model, Row, SqlError, SqlSession};
//!
//! #[derive(Model)]
//! #[model(table = "users")]
//! pub struct User {
//!     #[model(primary_key, auto_increment)]
//!     pub id: i64,
//!     #[model(unique)]
//!     pub email: String,
//!     pub name: String,
//! }
//!
//! impl FromRow for User {
//!     fn from_row(row: &Row) -> Result<Self, SqlError> {
//!         Ok(Self {
//!             id: row.get("id")?,
//!             email: row.get("email")?,
//!             name: row.get("name")?,
//!         })
//!     }
//! }
//!
//! fn example(db: &mut SqlSession) -> Result<(), SqlError> {
//!     let users = User::find(db)
//!         .filter(User::ID.ge(1_i64))
//!         .filter(User::NAME.like("A%"))
//!         .order_by(User::ID.desc())
//!         .limit(20)
//!         .all(db)?;
//!     let active = UserActiveModel {
//!         id: FieldState::NotSet,
//!         email: FieldState::Set("a@example.com".into()),
//!         name: FieldState::Set("Alice".into()),
//!     };
//!     User::create(db, active)?;
//!     Ok(())
//! }
//! ```
//!
//! Generated statements quote identifiers and bind values. SELECT uses $n
//! parameters because the parser does not accept ? in LIMIT/OFFSET; mutations
//! use positional ? parameters.
//!
//! This facade targets single-table models and CRUD. It does not provide SeaORM's
//! relations, eager loading, joins, migrations, schema reflection, or entity
//! generation. Those features require SQL capabilities that the embedded
//! executor does not currently implement.

pub use crate::sql::{
    ExecResult, FromRow, FromValue, QueryResult, Row, SqlError, SqlSession, SqlValue,
};
pub use nexusdb_orm_derive::Model;

mod api;
mod column;
mod condition;
mod model;
mod query;
mod values;

#[cfg(test)]
mod tests;

pub use api::{
    raw_execute, raw_query, raw_query_one, raw_query_opt, raw_query_result, transaction,
};
pub use column::{Column, Order};
pub use condition::Condition;
pub use model::{ActiveModel, Model, ToActiveModel};
pub use query::QueryBuilder;
pub use values::{FieldState, ToSqlValue};
