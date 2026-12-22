// ORM Model / ActiveModel traits 与写语句生成（从 orm.rs 拆出）。
use super::column::Column;
use super::condition::quote_ident;
use super::query::QueryBuilder;
use super::values::FieldState;
use super::*;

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

pub(super) fn insert_statement<A: ActiveModel>(
    model: &A,
) -> Result<(String, Vec<SqlValue>), SqlError> {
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

pub(super) fn update_statement<A: ActiveModel>(
    model: &A,
) -> Result<(String, Vec<SqlValue>), SqlError> {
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

pub(super) fn delete_statement<A: ActiveModel>(
    model: &A,
) -> Result<(String, Vec<SqlValue>), SqlError> {
    let sql = format!(
        "DELETE FROM {} WHERE {} = ?",
        quote_ident(A::Model::TABLE)?,
        quote_ident(A::Model::PRIMARY_KEY)?
    );
    Ok((sql, vec![model.primary_key_value()?]))
}
