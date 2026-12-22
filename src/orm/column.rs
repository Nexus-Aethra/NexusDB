// ORM 列引用与排序（从 orm.rs 拆出）。
use std::marker::PhantomData;

use super::condition::Predicate;
use super::*;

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
