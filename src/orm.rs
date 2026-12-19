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

use std::marker::PhantomData;

/// Conversion used by generated active models and predicates.
pub trait ToSqlValue {
    fn to_sql_value(&self) -> SqlValue;
}

impl<T: Clone + Into<SqlValue>> ToSqlValue for T {
    fn to_sql_value(&self) -> SqlValue {
        self.clone().into()
    }
}

/// The write state of one active-model field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FieldState<T> {
    Set(T),
    /// Persist SQL NULL.
    Unset,
    /// Do not include this field in INSERT/UPDATE.
    #[default]
    NotSet,
}

impl<T> FieldState<T> {
    pub fn is_set(&self) -> bool {
        matches!(self, Self::Set(_))
    }

    pub fn is_unset(&self) -> bool {
        matches!(self, Self::Unset)
    }

    pub fn is_not_set(&self) -> bool {
        matches!(self, Self::NotSet)
    }

    pub fn as_ref(&self) -> Option<&T> {
        match self {
            Self::Set(value) => Some(value),
            Self::Unset | Self::NotSet => None,
        }
    }
}

impl<T: ToSqlValue> FieldState<T> {
    pub fn to_sql_value(&self) -> FieldState<SqlValue> {
        match self {
            Self::Set(value) => FieldState::Set(value.to_sql_value()),
            Self::Unset => FieldState::Unset,
            Self::NotSet => FieldState::NotSet,
        }
    }
}

impl<T> From<T> for FieldState<T> {
    fn from(value: T) -> Self {
        Self::Set(value)
    }
}

/// A typed column reference.
pub struct Column<T> {
    name: &'static str,
    marker: PhantomData<fn() -> T>,
}

impl<T> Column<T> {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            marker: PhantomData,
        }
    }

    pub const fn name(&self) -> &'static str {
        self.name
    }

    pub fn asc(self) -> Order {
        Order::Asc(self.name)
    }
    pub fn desc(self) -> Order {
        Order::Desc(self.name)
    }

    pub fn is_null(self) -> Condition {
        Condition {
            node: Predicate::IsNull {
                column: self.name.to_owned(),
                negated: false,
            },
        }
    }

    pub fn is_not_null(self) -> Condition {
        Condition {
            node: Predicate::IsNull {
                column: self.name.to_owned(),
                negated: true,
            },
        }
    }
}

impl<T: ToSqlValue> Column<T> {
    pub fn eq(self, value: T) -> Condition {
        self.compare("=", value)
    }
    pub fn ne(self, value: T) -> Condition {
        self.compare("<>", value)
    }
    pub fn gt(self, value: T) -> Condition {
        self.compare(">", value)
    }
    pub fn ge(self, value: T) -> Condition {
        self.compare(">=", value)
    }
    pub fn lt(self, value: T) -> Condition {
        self.compare("<", value)
    }
    pub fn le(self, value: T) -> Condition {
        self.compare("<=", value)
    }

    /// Build a native, parameterized `IN` predicate.
    pub fn in_(self, values: impl IntoIterator<Item = T>) -> Condition {
        Condition {
            node: Predicate::Comparison {
                column: self.name.to_owned(),
                op: "IN",
                values: values
                    .into_iter()
                    .map(|value| value.to_sql_value())
                    .collect(),
            },
        }
    }

    fn compare(self, op: &'static str, value: T) -> Condition {
        Condition {
            node: Predicate::Comparison {
                column: self.name.to_owned(),
                op,
                values: vec![value.to_sql_value()],
            },
        }
    }
}

impl<T: AsRef<str>> Column<T> {
    pub fn like(self, pattern: impl AsRef<str>) -> Condition {
        Condition {
            node: Predicate::Comparison {
                column: self.name.to_owned(),
                op: "LIKE",
                values: vec![SqlValue::Str(pattern.as_ref().to_owned())],
            },
        }
    }
}

/// One ORDER BY term. A bare Column means ascending order.
pub enum Order {
    Asc(&'static str),
    Desc(&'static str),
}

impl<T> From<Column<T>> for Order {
    fn from(column: Column<T>) -> Self {
        Self::Asc(column.name)
    }
}

/// A composable, parameterized WHERE predicate.
#[derive(Debug, Clone, PartialEq)]
pub struct Condition {
    node: Predicate,
}

#[derive(Debug, Clone, PartialEq)]
enum Predicate {
    Comparison {
        column: String,
        op: &'static str,
        values: Vec<SqlValue>,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    And(Box<Condition>, Box<Condition>),
    Or(Box<Condition>, Box<Condition>),
    Not(Box<Condition>),
}

impl Condition {
    pub fn and(self, other: Self) -> Self {
        Self {
            node: Predicate::And(Box::new(self), Box::new(other)),
        }
    }

    pub fn or(self, other: Self) -> Self {
        Self {
            node: Predicate::Or(Box::new(self), Box::new(other)),
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn not(self) -> Self {
        <Self as std::ops::Not>::not(self)
    }

    /// Render with positional ? placeholders and return values in order.
    pub fn to_sql(&self) -> Result<(String, Vec<SqlValue>), SqlError> {
        let mut params = Vec::new();
        let sql = self.node.render(Placeholder::Question, &mut params)?;
        Ok((sql, params))
    }

    fn render(&self, style: Placeholder, params: &mut Vec<SqlValue>) -> Result<String, SqlError> {
        self.node.render(style, params)
    }
}

impl std::ops::Not for Condition {
    type Output = Self;

    fn not(self) -> Self {
        Self {
            node: Predicate::Not(Box::new(self)),
        }
    }
}

impl Predicate {
    fn render(&self, style: Placeholder, params: &mut Vec<SqlValue>) -> Result<String, SqlError> {
        match self {
            Self::Comparison { column, op, values } => {
                let column = quote_ident(column)?;
                if *op == "IN" {
                    if values.is_empty() {
                        return Ok("1 = 0".to_owned());
                    }
                    let placeholders = values
                        .iter()
                        .cloned()
                        .map(|value| Ok(bind_value(style, params, value)))
                        .collect::<Result<Vec<_>, SqlError>>()?;
                    return Ok(format!("{column} IN ({})", placeholders.join(", ")));
                }
                if values.len() != 1 {
                    return Err(SqlError::Bind(format!(
                        "comparison {op} requires exactly one value"
                    )));
                }
                let placeholder = bind_value(style, params, values[0].clone());
                Ok(format!("{column} {op} {placeholder}"))
            }
            Self::IsNull { column, negated } => {
                let column = quote_ident(column)?;
                Ok(if *negated {
                    format!("{column} IS NOT NULL")
                } else {
                    format!("{column} IS NULL")
                })
            }
            Self::And(left, right) => {
                let left = left.render(style, params)?;
                let right = right.render(style, params)?;
                Ok(format!("({left} AND {right})"))
            }
            Self::Or(left, right) => {
                let left = left.render(style, params)?;
                let right = right.render(style, params)?;
                Ok(format!("({left} OR {right})"))
            }
            Self::Not(inner) => {
                let inner = inner.render(style, params)?;
                Ok(format!("NOT ({inner})"))
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Placeholder {
    Question,
    Dollar,
}

fn bind_value(style: Placeholder, params: &mut Vec<SqlValue>, value: SqlValue) -> String {
    params.push(value);
    match style {
        Placeholder::Question => "?".to_owned(),
        Placeholder::Dollar => {
            let mut placeholder = String::from("$");
            placeholder.push_str(&params.len().to_string());
            placeholder
        }
    }
}

fn quote_ident(identifier: &str) -> Result<String, SqlError> {
    if identifier.is_empty() || identifier.contains(0 as char) {
        return Err(SqlError::Bind(format!(
            "invalid SQL identifier: {identifier:?}"
        )));
    }
    let mut quoted = String::new();
    quoted.push('"');
    for character in identifier.chars() {
        if character == '"' {
            quoted.push('"');
        }
        quoted.push(character);
    }
    quoted.push('"');
    Ok(quoted)
}

/// A single-table model query builder.
pub struct QueryBuilder<T: Model> {
    predicate: Option<Condition>,
    order: Vec<Order>,
    limit: Option<u64>,
    offset: Option<u64>,
    marker: PhantomData<fn() -> T>,
}

impl<T: Model> QueryBuilder<T> {
    pub fn new() -> Self {
        Self {
            predicate: None,
            order: Vec::new(),
            limit: None,
            offset: None,
            marker: PhantomData,
        }
    }

    pub fn filter(self, condition: Condition) -> Self {
        self.and(condition)
    }

    pub fn and(mut self, condition: Condition) -> Self {
        self.predicate = Some(match self.predicate.take() {
            Some(existing) => existing.and(condition),
            None => condition,
        });
        self
    }

    pub fn or(mut self, condition: Condition) -> Self {
        self.predicate = Some(match self.predicate.take() {
            Some(existing) => existing.or(condition),
            None => condition,
        });
        self
    }

    pub fn order_by<O: Into<Order>>(mut self, order: O) -> Self {
        self.order.push(order.into());
        self
    }

    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }
    pub fn offset(mut self, offset: u64) -> Self {
        self.offset = Some(offset);
        self
    }

    /// Build SELECT with explicit $n parameters, including pagination.
    pub fn build_select(&self) -> Result<(String, Vec<SqlValue>), SqlError> {
        if T::COLUMNS.is_empty() {
            return Err(SqlError::Bind(format!("model {} has no columns", T::TABLE)));
        }
        let columns = T::COLUMNS
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        let mut sql = format!("SELECT {columns} FROM {}", quote_ident(T::TABLE)?);
        let mut params = Vec::new();
        if let Some(predicate) = &self.predicate {
            sql.push_str(" WHERE ");
            sql.push_str(&predicate.render(Placeholder::Dollar, &mut params)?);
        }
        if !self.order.is_empty() {
            let terms = self
                .order
                .iter()
                .map(|order| match order {
                    Order::Asc(column) => Ok(format!("{} ASC", quote_ident(column)?)),
                    Order::Desc(column) => Ok(format!("{} DESC", quote_ident(column)?)),
                })
                .collect::<Result<Vec<_>, SqlError>>()?;
            sql.push_str(" ORDER BY ");
            sql.push_str(&terms.join(", "));
        }
        append_pagination(&mut sql, &mut params, self.limit, self.offset)?;
        Ok((sql, params))
    }

    /// Build a server-side COUNT query. Ordering and pagination are
    /// intentionally omitted so they cannot change the count.
    pub fn build_count(&self) -> Result<(String, Vec<SqlValue>), SqlError> {
        let mut sql = format!("SELECT COUNT(*) FROM {}", quote_ident(T::TABLE)?);
        let mut params = Vec::new();
        if let Some(predicate) = &self.predicate {
            sql.push_str(" WHERE ");
            sql.push_str(&predicate.render(Placeholder::Dollar, &mut params)?);
        }
        Ok((sql, params))
    }

    pub fn build_delete(&self) -> Result<(String, Vec<SqlValue>), SqlError> {
        let mut sql = format!("DELETE FROM {}", quote_ident(T::TABLE)?);
        let mut params = Vec::new();
        if let Some(predicate) = &self.predicate {
            sql.push_str(" WHERE ");
            sql.push_str(&predicate.render(Placeholder::Question, &mut params)?);
        }
        Ok((sql, params))
    }

    pub fn all(self, db: &mut SqlSession) -> Result<Vec<T>, SqlError> {
        let (sql, params) = self.build_select()?;
        db.query_as(&sql, &params)
    }

    /// Return one row, forcing LIMIT 1. Missing rows produce an error because
    /// SqlError has no dedicated not-found variant.
    pub fn one(mut self, db: &mut SqlSession) -> Result<T, SqlError> {
        self.limit = Some(1);
        let (sql, params) = self.build_select()?;
        db.query_opt(&sql, &params)?
            .ok_or_else(|| SqlError::Internal(format!("no row found in {}", T::TABLE)))
    }

    pub fn count(self, db: &mut SqlSession) -> Result<u64, SqlError> {
        let (sql, params) = self.build_count()?;
        let result = db.query(&sql, &params)?;
        let row = result
            .rows
            .first()
            .ok_or_else(|| SqlError::Internal(format!("COUNT returned no row for {}", T::TABLE)))?;
        let count = row.get_at::<i64>(0)?;
        u64::try_from(count)
            .map_err(|_| SqlError::Internal(format!("COUNT returned a negative value: {count}")))
    }

    /// With no predicate this deliberately deletes every row in the table.
    pub fn delete(self, db: &mut SqlSession) -> Result<ExecResult, SqlError> {
        let (sql, params) = self.build_delete()?;
        db.execute(&sql, &params)
    }
}

impl<T: Model> Default for QueryBuilder<T> {
    fn default() -> Self {
        Self::new()
    }
}

fn append_pagination(
    sql: &mut String,
    params: &mut Vec<SqlValue>,
    limit: Option<u64>,
    offset: Option<u64>,
) -> Result<(), SqlError> {
    if let Some(limit) = limit {
        let value = pagination_value(limit)?;
        sql.push_str(&format!(
            " LIMIT {}",
            bind_value(Placeholder::Dollar, params, value)
        ));
    }
    if let Some(offset) = offset {
        let value = pagination_value(offset)?;
        sql.push_str(&format!(
            " OFFSET {}",
            bind_value(Placeholder::Dollar, params, value)
        ));
    }
    Ok(())
}

fn pagination_value(value: u64) -> Result<SqlValue, SqlError> {
    let value = u32::try_from(value)
        .map_err(|_| SqlError::Bind("LIMIT/OFFSET exceeds the SQL parser u32 range".to_owned()))?;
    Ok(SqlValue::Int(i64::from(value)))
}

/// A mapped table model. Implement FromRow by hand, then derive this trait.
pub trait Model: FromRow + Sized {
    type ActiveModel: ActiveModel<Model = Self>;
    const TABLE: &'static str;
    const PRIMARY_KEY: &'static str;
    const COLUMNS: &'static [&'static str];
    const UNIQUE_COLUMNS: &'static [&'static str] = &[];

    fn find(_db: &mut SqlSession) -> QueryBuilder<Self> {
        QueryBuilder::new()
    }

    fn find_by_id<V: Into<SqlValue>>(db: &mut SqlSession, id: V) -> Result<Option<Self>, SqlError> {
        let (sql, params) = QueryBuilder::<Self>::new()
            .filter(Column::<SqlValue>::new(Self::PRIMARY_KEY).eq(id.into()))
            .limit(1)
            .build_select()?;
        db.query_opt(&sql, &params)
    }

    fn create(db: &mut SqlSession, model: Self::ActiveModel) -> Result<ExecResult, SqlError> {
        model.insert(db)
    }
    fn update(db: &mut SqlSession, model: Self::ActiveModel) -> Result<ExecResult, SqlError> {
        model.update(db)
    }
    fn delete(db: &mut SqlSession, model: Self::ActiveModel) -> Result<ExecResult, SqlError> {
        model.delete(db)
    }
}

/// The typed, writable representation of a model.
pub trait ActiveModel: Sized {
    type Model: Model<ActiveModel = Self>;
    const AUTO_INCREMENT_COLUMNS: &'static [&'static str] = &[];

    fn fields(&self) -> Vec<(&'static str, FieldState<SqlValue>)>;

    fn primary_key_value(&self) -> Result<SqlValue, SqlError> {
        for (name, state) in self.fields() {
            if name == Self::Model::PRIMARY_KEY {
                return match state {
                    FieldState::Set(value) => Ok(value),
                    FieldState::Unset | FieldState::NotSet => Err(SqlError::Bind(format!(
                        "primary key {} must be Set for this operation",
                        Self::Model::PRIMARY_KEY
                    ))),
                };
            }
        }
        Err(SqlError::ColumnNotFound(
            Self::Model::PRIMARY_KEY.to_owned(),
        ))
    }

    fn insert(self, db: &mut SqlSession) -> Result<ExecResult, SqlError> {
        let (sql, params) = insert_statement(&self)?;
        db.execute(&sql, &params)
    }

    fn update(self, db: &mut SqlSession) -> Result<ExecResult, SqlError> {
        let (sql, params) = update_statement(&self)?;
        db.execute(&sql, &params)
    }

    fn delete(self, db: &mut SqlSession) -> Result<ExecResult, SqlError> {
        let (sql, params) = delete_statement(&self)?;
        db.execute(&sql, &params)
    }
}

/// Serde-independent conversion into a typed active model.
pub trait ToActiveModel: Sized {
    type Model: Model;
    type ActiveModel: ActiveModel<Model = Self::Model>;
    fn into_active(self) -> Self::ActiveModel;

    fn to_active(&self) -> Self::ActiveModel
    where
        Self: Clone,
    {
        self.clone().into_active()
    }
}

fn insert_statement<A: ActiveModel>(model: &A) -> Result<(String, Vec<SqlValue>), SqlError> {
    let mut columns = Vec::new();
    let mut params = Vec::new();
    let mut placeholders = Vec::new();
    for (name, state) in model.fields() {
        if matches!(state, FieldState::NotSet) {
            continue;
        }
        if A::AUTO_INCREMENT_COLUMNS.contains(&name) && !matches!(&state, FieldState::Set(_)) {
            continue;
        }
        let value = match state {
            FieldState::Set(value) => value,
            FieldState::Unset => SqlValue::Null,
            FieldState::NotSet => continue,
        };
        columns.push(name.to_owned());
        params.push(value);
        placeholders.push("?");
    }
    if columns.is_empty() {
        let primary_key = A::Model::PRIMARY_KEY;
        if A::AUTO_INCREMENT_COLUMNS.contains(&primary_key) {
            columns.push(primary_key.to_owned());
            params.push(SqlValue::Null);
            placeholders.push("?");
        } else {
            return Err(SqlError::Bind(
                "cannot insert a model with no Set or Unset fields".to_owned(),
            ));
        }
    }
    let columns = columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let sql = format!(
        "INSERT INTO {} ({columns}) VALUES ({})",
        quote_ident(A::Model::TABLE)?,
        placeholders.join(", ")
    );
    Ok((sql, params))
}

fn update_statement<A: ActiveModel>(model: &A) -> Result<(String, Vec<SqlValue>), SqlError> {
    let mut assignments = Vec::new();
    let mut params = Vec::new();
    for (name, state) in model.fields() {
        if name == A::Model::PRIMARY_KEY || matches!(state, FieldState::NotSet) {
            continue;
        }
        let value = match state {
            FieldState::Set(value) => value,
            FieldState::Unset => SqlValue::Null,
            FieldState::NotSet => continue,
        };
        assignments.push(format!("{} = ?", quote_ident(name)?));
        params.push(value);
    }
    if assignments.is_empty() {
        return Err(SqlError::Bind(
            "cannot update a model with no changed fields".to_owned(),
        ));
    }
    params.push(model.primary_key_value()?);
    let sql = format!(
        "UPDATE {} SET {} WHERE {} = ?",
        quote_ident(A::Model::TABLE)?,
        assignments.join(", "),
        quote_ident(A::Model::PRIMARY_KEY)?
    );
    Ok((sql, params))
}

fn delete_statement<A: ActiveModel>(model: &A) -> Result<(String, Vec<SqlValue>), SqlError> {
    let sql = format!(
        "DELETE FROM {} WHERE {} = ?",
        quote_ident(A::Model::TABLE)?,
        quote_ident(A::Model::PRIMARY_KEY)?
    );
    Ok((sql, vec![model.primary_key_value()?]))
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[derive(Debug, Clone, PartialEq)]
    struct User {
        id: i64,
        email: String,
        name: String,
    }

    impl User {
        const ID: Column<i64> = Column::new("id");
        const EMAIL: Column<String> = Column::new("email");
        const NAME: Column<String> = Column::new("name");
    }

    impl FromRow for User {
        fn from_row(row: &Row) -> Result<Self, SqlError> {
            Ok(Self {
                id: row.get("id")?,
                email: row.get("email")?,
                name: row.get("name")?,
            })
        }
    }

    #[derive(Debug, Clone, PartialEq, Default)]
    struct UserActiveModel {
        id: FieldState<i64>,
        email: FieldState<String>,
        name: FieldState<String>,
    }

    impl From<User> for UserActiveModel {
        fn from(model: User) -> Self {
            Self {
                id: FieldState::Set(model.id),
                email: FieldState::Set(model.email),
                name: FieldState::Set(model.name),
            }
        }
    }

    impl ActiveModel for UserActiveModel {
        type Model = User;
        const AUTO_INCREMENT_COLUMNS: &'static [&'static str] = &["id"];

        fn fields(&self) -> Vec<(&'static str, FieldState<SqlValue>)> {
            vec![
                ("id", self.id.to_sql_value()),
                ("email", self.email.to_sql_value()),
                ("name", self.name.to_sql_value()),
            ]
        }
    }

    impl Model for User {
        type ActiveModel = UserActiveModel;
        const TABLE: &'static str = "users";
        const PRIMARY_KEY: &'static str = "id";
        const COLUMNS: &'static [&'static str] = &["id", "email", "name"];
        const UNIQUE_COLUMNS: &'static [&'static str] = &["email"];
    }

    impl ToActiveModel for User {
        type Model = User;
        type ActiveModel = UserActiveModel;

        fn into_active(self) -> Self::ActiveModel {
            self.into()
        }
    }

    #[test]
    fn manual_from_row_maps_columns_by_name() {
        let columns: Arc<[crate::sql::ColumnMeta]> = Arc::from(vec![
            crate::sql::ColumnMeta {
                name: "id".into(),
                ty: crate::sql::SqlType::Int,
                nullable: false,
            },
            crate::sql::ColumnMeta {
                name: "email".into(),
                ty: crate::sql::SqlType::Str,
                nullable: false,
            },
            crate::sql::ColumnMeta {
                name: "name".into(),
                ty: crate::sql::SqlType::Str,
                nullable: false,
            },
        ]);
        let row = Row {
            columns,
            values: vec![
                SqlValue::Int(7),
                SqlValue::Str("a@example.com".into()),
                SqlValue::Str("Alice".into()),
            ],
        };
        assert_eq!(
            User::from_row(&row).unwrap(),
            User {
                id: 7,
                email: "a@example.com".into(),
                name: "Alice".into(),
            }
        );
    }

    #[test]
    fn predicates_are_grouped_and_parameterized() {
        let condition = User::ID.ge(10).and(
            User::NAME
                .like("A%")
                .or(User::EMAIL.in_(vec!["a".to_owned(), "b".to_owned()])),
        );
        let (sql, params) = condition.to_sql().unwrap();
        assert_eq!(
            sql,
            r#"("id" >= ? AND ("name" LIKE ? OR "email" IN (?, ?)))"#
        );
        assert_eq!(
            params,
            vec![
                SqlValue::Int(10),
                SqlValue::Str("A%".into()),
                SqlValue::Str("a".into()),
                SqlValue::Str("b".into()),
            ]
        );
        assert_eq!(User::ID.in_(Vec::<i64>::new()).to_sql().unwrap().0, "1 = 0");
        assert_eq!(User::ID.is_null().to_sql().unwrap().0, r#""id" IS NULL"#);
        assert_eq!(
            User::ID.is_not_null().to_sql().unwrap().0,
            r#""id" IS NOT NULL"#
        );
    }

    #[test]
    fn select_binds_filters_order_limit_and_offset() {
        let query = QueryBuilder::<User>::new()
            .filter(User::ID.ge(10))
            .filter(User::NAME.ne("root".to_owned()))
            .order_by(User::ID.desc())
            .limit(5)
            .offset(2);
        let (sql, params) = query.build_select().unwrap();
        assert_eq!(
            sql,
            r#"SELECT "id", "email", "name" FROM "users" WHERE ("id" >= $1 AND "name" <> $2) ORDER BY "id" DESC LIMIT $3 OFFSET $4"#
        );
        assert_eq!(
            params,
            vec![
                SqlValue::Int(10),
                SqlValue::Str("root".into()),
                SqlValue::Int(5),
                SqlValue::Int(2),
            ]
        );
    }

    #[test]
    fn count_ignores_pagination_and_delete_uses_question_parameters() {
        let query = QueryBuilder::<User>::new()
            .filter(User::ID.ge(10))
            .order_by(User::ID.asc())
            .limit(5)
            .offset(2);
        assert_eq!(
            query.build_count().unwrap().0,
            r#"SELECT COUNT(*) FROM "users" WHERE "id" >= $1"#
        );
        let (sql, params) = query.build_delete().unwrap();
        assert_eq!(sql, r#"DELETE FROM "users" WHERE "id" >= ?"#);
        assert_eq!(params, vec![SqlValue::Int(10)]);
    }

    #[test]
    fn active_model_statements_honor_field_states() {
        let active = UserActiveModel {
            id: FieldState::NotSet,
            email: FieldState::Set("a@example.com".into()),
            name: FieldState::Unset,
        };
        let (sql, params) = insert_statement(&active).unwrap();
        assert_eq!(
            sql,
            r#"INSERT INTO "users" ("email", "name") VALUES (?, ?)"#
        );
        assert_eq!(
            params,
            vec![SqlValue::Str("a@example.com".into()), SqlValue::Null]
        );

        let (sql, params) = insert_statement(&UserActiveModel::default()).unwrap();
        assert_eq!(sql, r#"INSERT INTO "users" ("id") VALUES (?)"#);
        assert_eq!(params, vec![SqlValue::Null]);

        let active = UserActiveModel {
            id: FieldState::Set(7),
            email: FieldState::Set("new@example.com".into()),
            name: FieldState::NotSet,
        };
        let (sql, params) = update_statement(&active).unwrap();
        assert_eq!(sql, r#"UPDATE "users" SET "email" = ? WHERE "id" = ?"#);
        assert_eq!(
            params,
            vec![SqlValue::Str("new@example.com".into()), SqlValue::Int(7)]
        );
        assert_eq!(
            delete_statement(&active).unwrap(),
            (
                r#"DELETE FROM "users" WHERE "id" = ?"#.to_owned(),
                vec![SqlValue::Int(7)]
            )
        );
    }

    #[test]
    fn model_to_active_model_conversion_sets_every_field() {
        let model = User {
            id: 3,
            email: "a@example.com".into(),
            name: "Alice".into(),
        };
        let active = model.to_active();
        assert_eq!(active.id, FieldState::Set(3));
        assert_eq!(active.email, FieldState::Set("a@example.com".into()));
        assert_eq!(active.name, FieldState::Set("Alice".into()));
        assert!(UserActiveModel::default().id.is_not_set());
    }

    #[test]
    fn identifiers_are_quoted_and_invalid_values_are_rejected() {
        assert_eq!(quote_ident("a\"b").unwrap(), r#""a""b""#);
        assert!(quote_ident("").is_err());
        assert!(quote_ident("a\0b").is_err());
        assert!(
            QueryBuilder::<User>::new()
                .limit(u64::MAX)
                .build_select()
                .is_err()
        );
    }
}
