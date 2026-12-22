// ORM 单元测试（从 orm.rs 拆出）。

use super::condition::quote_ident;
use super::model::{delete_statement, insert_statement, update_statement};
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
