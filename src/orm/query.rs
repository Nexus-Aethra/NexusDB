// ORM QueryBuilder（从 orm.rs 拆出）。
use std::marker::PhantomData;

use super::condition::{Condition, Placeholder, bind_value, quote_ident};
use super::model::Model;
use super::*;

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
