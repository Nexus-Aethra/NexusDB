// ORM WHERE 条件与 SQL 渲染（从 orm.rs 拆出）。
use super::*;

/// A composable, parameterized WHERE predicate.
#[derive(Debug, Clone, PartialEq)]
pub struct Condition {
    pub(super) node: Predicate,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Predicate {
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

    pub(super) fn render(
        &self,
        style: Placeholder,
        params: &mut Vec<SqlValue>,
    ) -> Result<String, SqlError> {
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
pub(super) enum Placeholder {
    Question,
    Dollar,
}

pub(super) fn bind_value(
    style: Placeholder,
    params: &mut Vec<SqlValue>,
    value: SqlValue,
) -> String {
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

pub(super) fn quote_ident(identifier: &str) -> Result<String, SqlError> {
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
