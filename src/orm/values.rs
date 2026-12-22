// ORM 值转换与 FieldState（从 orm.rs 拆出）。
use super::*;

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
