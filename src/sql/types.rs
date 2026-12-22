//! Public embedded SQL value and result types.

use super::*;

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
